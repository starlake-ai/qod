#include "exchange_flight.hpp"

#include "exchange_codec.hpp"
#include "json.hpp"
#include "json_writer.hpp"

#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"

#include <arrow/buffer.h>
#include <arrow/c/bridge.h>
#include <arrow/flight/client.h>
#include <arrow/flight/server.h>
#include <arrow/flight/server_middleware.h>
#include <arrow/record_batch.h>
#include <grpc/impl/channel_arg_names.h>
#include <grpcpp/server_builder.h>

#include <map>
#include <mutex>
#include <stdexcept>

namespace qod {

namespace flight = arrow::flight;

namespace {

//! The longest stream descriptor a receiver reads: two small members.
constexpr size_t kMaxDescriptorBytes = 256;

//! The key the admission middleware is registered and looked up under.
constexpr const char *kAdmissionKey = "qod-exchange-admission";

//! What a sender leaves of the bound for FlightData's own framing (its field tags and lengths), which Arrow's
//! write limit does not count.
constexpr int64_t kFlightDataFramingBytes = 1024;

//! The text of a failed status, without what Arrow and gRPC append after it.
std::string Message(const arrow::Status &status) {
	auto text = status.message();
	for (auto *tail : {". gRPC client debug context", ". Client context:", ". Detail:"}) {
		auto cut = text.find(tail);
		if (cut != std::string::npos) {
			text = text.substr(0, cut);
		}
	}
	return text;
}

void Check(const arrow::Status &status) {
	if (!status.ok()) {
		throw std::runtime_error(Message(status));
	}
}

template <class T>
T Check(arrow::Result<T> result) {
	Check(result.status());
	return std::move(result).ValueOrDie();
}

std::string RowCount(int64_t rows) {
	return CanonicalJson(JsonObject({{"rows", JsonInt(rows)}}));
}

//! Releases a C schema it was handed, whatever happens.
struct SchemaGuard {
	ArrowSchema schema;
	SchemaGuard() {
		schema.release = nullptr;
	}
	~SchemaGuard() {
		if (schema.release) {
			schema.release(&schema);
		}
	}
};

//! A refusal of the stream before or while reading it: never more than "QoD: ..." text.
[[noreturn]] void Refuse(const std::string &why) {
	throw std::invalid_argument("QoD: exchange stream refused: " + why);
}

//! The partition a stream's descriptor names.
int64_t ReadDescriptor(const flight::FlightDescriptor &descriptor) {
	if (descriptor.type != flight::FlightDescriptor::CMD || descriptor.cmd.size() > kMaxDescriptorBytes) {
		Refuse("its descriptor is not an exchange stream's");
	}
	try {
		auto json = ParseJson(descriptor.cmd);
		if (json.kind != JsonValue::Kind::OBJECT || json.object.size() != 2 ||
		    json.Get("v", JsonValue::Kind::INTEGER).integer != kExchangeStreamVersion) {
			Refuse("its descriptor is not an exchange stream's");
		}
		return json.Get("partition", JsonValue::Kind::INTEGER).integer;
	} catch (std::invalid_argument &error) {
		if (std::string(error.what()).rfind("QoD:", 0) == 0) {
			throw;
		}
		Refuse("its descriptor is not an exchange stream's");
	}
}

//! The one value of header `name`, or a refusal naming what the stream lacks.
std::string OneHeader(const flight::CallHeaders &headers, const char *name, const std::string &what) {
	auto [first, last] = headers.equal_range(name);
	if (first == last || std::next(first) != last) {
		throw std::invalid_argument(std::string(kCredentialRefused) + ": the stream does not carry one " + what);
	}
	return std::string(first->second);
}

//! What a stream's headers admitted, kept for its handler.
class Admission : public flight::ServerMiddleware {
public:
	Admission(ExchangeCredential credential, int64_t partition)
	    : credential(std::move(credential)), partition(partition) {
	}
	std::string name() const override {
		return kAdmissionKey;
	}
	void SendingHeaders(flight::AddCallHeaders *) override {
	}
	void CallCompleted(const arrow::Status &) override {
	}

	const ExchangeCredential credential;
	const int64_t partition;
};

//! Admits a call from its headers when it starts: before the handler runs and before any message is read, so a
//! refused peer's message stays in gRPC's stream window, unread, until the call ends.
class AdmissionFactory : public flight::ServerMiddlewareFactory {
public:
	explicit AdmissionFactory(std::shared_ptr<ExchangeNode> node) : node_(std::move(node)) {
	}

	arrow::Status StartCall(const flight::CallInfo &info, const flight::ServerCallContext &context,
	                        std::shared_ptr<flight::ServerMiddleware> *middleware) override {
		if (info.method != flight::FlightMethod::DoPut) {
			return Unauthenticated("QoD: exchange call refused: the exchange serves DoPut streams only");
		}
		try {
			auto &headers = context.incoming_headers();
			auto credential = OneHeader(headers, kExchangeCredentialHeader, "credential");
			auto partition_text = OneHeader(headers, kExchangePartitionHeader, "partition");
			if (partition_text.empty() || partition_text.size() > 18 ||
			    partition_text.find_first_not_of("0123456789") != std::string::npos) {
				throw std::invalid_argument(std::string(kCredentialRefused) + ": the stream does not carry one partition");
			}
			auto partition = std::stoll(partition_text);
			*middleware = std::make_shared<Admission>(node_->Admit(credential, partition), partition);
			return arrow::Status::OK();
		} catch (std::exception &error) {
			std::string text = error.what();
			return Unauthenticated(text.rfind("QoD:", 0) == 0 ? text : std::string(kCredentialRefused) + ": " + text);
		}
	}

private:
	static arrow::Status Unauthenticated(const std::string &text) {
		return flight::MakeFlightError(flight::FlightStatusCode::Unauthenticated, text);
	}

	std::shared_ptr<ExchangeNode> node_;
};

class Receiver : public flight::FlightServerBase {
public:
	Receiver(duckdb::DatabaseInstance &db, std::shared_ptr<ExchangeNode> node) : db_(db), node_(std::move(node)) {
	}

	arrow::Status DoPut(const flight::ServerCallContext &context, std::unique_ptr<flight::FlightMessageReader> reader,
	                    std::unique_ptr<flight::FlightMetadataWriter> writer) override {
		try {
			// Every call reaching a handler was admitted (AdmissionFactory refuses the others).
			auto *admission = static_cast<Admission *>(context.GetMiddleware(kAdmissionKey));
			if (!admission) {
				Refuse("it was not admitted");
			}
			Receive(*admission, *reader, *writer);
			return arrow::Status::OK();
		} catch (std::exception &error) {
			std::string text = error.what();
			if (text.rfind("QoD:", 0) != 0) {
				text = "QoD: exchange stream refused: " + text;
			}
			return arrow::Status::Invalid(text);
		}
	}

private:
	void Receive(const Admission &admission, flight::FlightMessageReader &reader, flight::FlightMetadataWriter &writer) {
		if (ReadDescriptor(reader.descriptor()) != admission.partition) {
			Refuse("its descriptor names another partition than its headers");
		}
		auto schema = Check(reader.GetSchema());
		SchemaGuard exported;
		Check(arrow::ExportSchema(*schema, &exported.schema));
		duckdb::Connection connection(db_);
		ArrowRowReader rows_reader(*connection.context, exported.schema);
		duckdb::ColumnDataCollection rows(node_->Store().Buffers(), rows_reader.Types());
		int64_t counted = -1;
		while (true) {
			// A stream cut short ends the reader; a message it cannot decode fails it (Arrow's IPC reader checks a
			// message's layout against the batch it declares). What it leaves, ValidateFull checks below: DuckDB's
			// Arrow scan trusts every length and offset it is handed.
			auto next = reader.Next();
			if (!next.ok()) {
				Refuse("a malformed batch: " + Message(next.status()));
			}
			auto chunk = Check(std::move(next));
			if (!chunk.data && !chunk.app_metadata) {
				break;
			}
			if (counted >= 0) {
				Refuse("a message follows its row count");
			}
			if (chunk.data) {
				if (chunk.app_metadata) {
					Refuse("a batch carries metadata");
				}
				auto valid = chunk.data->ValidateFull();
				if (!valid.ok()) {
					Refuse("a malformed batch: " + Message(valid));
				}
				ArrowArray array;
				array.release = nullptr;
				Check(arrow::ExportRecordBatch(*chunk.data, &array));
				rows_reader.Append(array, rows);
				continue;
			}
			try {
				auto json = ParseJson(chunk.app_metadata->ToString());
				counted = json.Get("rows", JsonValue::Kind::INTEGER).integer;
			} catch (std::invalid_argument &) {
				Refuse("its row count is malformed");
			}
			if (counted < 0) {
				Refuse("its row count is malformed");
			}
		}
		if (counted < 0) {
			throw std::invalid_argument("QoD: exchange stream incomplete: it ended without its row count");
		}
		auto arrived = static_cast<int64_t>(rows.Count());
		if (arrived != counted) {
			throw std::invalid_argument("QoD: exchange stream incomplete: " + std::to_string(arrived) +
			                            " rows arrived, the sender counted " + std::to_string(counted));
		}
		node_->Deliver(admission.credential, admission.partition, rows);
		Check(writer.WriteMetadata(*arrow::Buffer::FromString(RowCount(counted))));
	}

	duckdb::DatabaseInstance &db_;
	std::shared_ptr<ExchangeNode> node_;
};

class FlightExchangeServer : public ExchangeServer {
public:
	explicit FlightExchangeServer(std::unique_ptr<Receiver> receiver) : receiver_(std::move(receiver)) {
	}
	~FlightExchangeServer() override {
		Shutdown();
	}
	int Port() const override {
		return receiver_->port();
	}
	void Shutdown() override {
		std::lock_guard<std::mutex> lock(mutex_);
		if (!stopped_) {
			stopped_ = true;
			(void)receiver_->Shutdown();
			(void)receiver_->Wait();
		}
	}

private:
	std::unique_ptr<Receiver> receiver_;
	std::mutex mutex_;
	bool stopped_ = false;
};

class FlightTransport : public ExchangeTransport {
public:
	void Send(duckdb::ClientContext &context, const std::string &address, const std::string &credential,
	          int64_t partition, duckdb::ColumnDataCollection &rows) override {
		auto client = ClientFor(address);
		ArrowRowWriter writer(context, rows.Types());
		SchemaGuard exported;
		writer.Schema(exported.schema);
		auto schema = Check(arrow::ImportSchema(&exported.schema));
		auto descriptor = flight::FlightDescriptor::Command(
		    CanonicalJson(JsonObject({{"partition", JsonInt(partition)}, {"v", JsonInt(kExchangeStreamVersion)}})));
		// The receiver admits the stream from these headers before it reads a message.
		flight::FlightCallOptions call;
		call.headers.emplace_back(kExchangeCredentialHeader, credential);
		call.headers.emplace_back(kExchangePartitionHeader, std::to_string(partition));
		auto put = Check(client->DoPut(call, descriptor, schema));
		// A failed write means the receiver ended the stream: its own status says why.
		auto fail = [&](const arrow::Status &status) {
			auto closed = put.writer->Close();
			throw std::runtime_error(Message(closed.ok() ? status : closed));
		};
		duckdb::ColumnDataScanState scan;
		rows.InitializeScan(scan);
		duckdb::DataChunk chunk;
		rows.InitializeScanChunk(chunk);
		while (rows.Scan(scan, chunk)) {
			if (context.IsInterrupted()) {
				(void)put.writer->Close();
				throw duckdb::InterruptException();
			}
			ArrowArray array;
			array.release = nullptr;
			writer.Rows(chunk, array);
			auto batch = arrow::ImportRecordBatch(&array, schema);
			if (!batch.ok()) {
				fail(batch.status());
			}
			int64_t past = 0;
			auto wrote = WriteBounded(*put.writer, **batch, past);
			if (past > 0) {
				// Nothing of the row was written: the stream ends without its row count, so the receiver
				// appends none of it.
				(void)put.writer->Close();
				throw std::runtime_error("a row takes " + std::to_string(past) + " bytes, past the exchange's bound of " +
				                         std::to_string(kMaxExchangeMessageBytes) + " bytes per message");
			}
			if (!wrote.ok()) {
				fail(wrote);
			}
		}
		auto counted = static_cast<int64_t>(rows.Count());
		auto status = put.writer->WriteMetadata(arrow::Buffer::FromString(RowCount(counted)));
		if (status.ok()) {
			status = put.writer->DoneWriting();
		}
		if (!status.ok()) {
			fail(status);
		}
		std::shared_ptr<arrow::Buffer> ack;
		auto read = put.reader->ReadMetadata(&ack);
		auto closed = put.writer->Close();
		Check(closed);
		Check(read);
		if (!ack || ack->ToString() != RowCount(counted)) {
			throw std::runtime_error("the receiver did not acknowledge the stream's rows");
		}
	}

private:
	//! Writes `batch`, in halves while a half is past the client's write limit. A single row past it is not
	//! written: `past` is then its message's size.
	static arrow::Status WriteBounded(flight::FlightStreamWriter &writer, const arrow::RecordBatch &batch,
	                                  int64_t &past) {
		auto status = writer.WriteRecordBatch(batch);
		auto too_large = flight::FlightWriteSizeStatusDetail::UnwrapStatus(status);
		if (!too_large) {
			return status;
		}
		if (batch.num_rows() <= 1) {
			past = too_large->actual();
			return status;
		}
		auto half = batch.num_rows() / 2;
		auto first = WriteBounded(writer, *batch.Slice(0, half), past);
		if (!first.ok()) {
			return first;
		}
		return WriteBounded(writer, *batch.Slice(half), past);
	}

	std::shared_ptr<flight::FlightClient> ClientFor(const std::string &address) {
		std::lock_guard<std::mutex> lock(mutex_);
		auto found = clients_.find(address);
		if (found != clients_.end()) {
			return found->second;
		}
		auto colon = address.rfind(':');
		auto location = Check(flight::Location::ForGrpcTcp(address.substr(0, colon), std::stoi(address.substr(colon + 1))));
		auto options = flight::FlightClientOptions::Defaults();
		options.write_size_limit_bytes = kMaxExchangeMessageBytes - kFlightDataFramingBytes;
		std::shared_ptr<flight::FlightClient> client = Check(flight::FlightClient::Connect(location, options));
		clients_.emplace(address, client);
		return client;
	}

	std::mutex mutex_;
	//! One client per peer address: gRPC keeps one connection per client and multiplexes its streams.
	std::map<std::string, std::shared_ptr<flight::FlightClient>> clients_;
};

} // namespace

std::unique_ptr<ExchangeServer> StartExchangeServer(duckdb::DatabaseInstance &db, std::shared_ptr<ExchangeNode> node,
                                                    const std::string &host, int port) {
	auto receiver = std::make_unique<Receiver>(db, node);
	try {
		auto location = Check(flight::Location::ForGrpcTcp(host, port));
		flight::FlightServerOptions options(location);
		options.middleware.emplace_back(kAdmissionKey, std::make_shared<AdmissionFactory>(node));
		options.builder_hook = [](void *hooked) {
			auto *builder = static_cast<grpc::ServerBuilder *>(hooked);
			// Arrow lifts gRPC's receive limit; the exchange bounds the messages of the streams it admitted again.
			builder->SetMaxReceiveMessageSize(static_cast<int>(kMaxExchangeMessageBytes));
			// Every stream's window is fixed. With BDP probing on, gRPC sizes the window of each new stream of a
			// connection from that connection's traffic, so a peer could grow it on its own connection with
			// streams the middleware refuses.
			builder->AddChannelArgument(GRPC_ARG_HTTP2_BDP_PROBE, 0);
			builder->AddChannelArgument(GRPC_ARG_HTTP2_STREAM_LOOKAHEAD_BYTES,
			                            static_cast<int>(kExchangeStreamWindowBytes));
		};
		Check(receiver->Init(options));
	} catch (std::runtime_error &error) {
		throw std::runtime_error("cannot serve the exchange on " + host + ":" + std::to_string(port) + ": " +
		                         error.what());
	}
	return std::make_unique<FlightExchangeServer>(std::move(receiver));
}

std::shared_ptr<ExchangeTransport> MakeFlightTransport() {
	return std::make_shared<FlightTransport>();
}

} // namespace qod
