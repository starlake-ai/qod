#include "split_ast.hpp"

#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/query_node/recursive_cte_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"

#include <map>
#include <set>

namespace qod {

using namespace duckdb;

std::string FoldIdentifier(const std::string &name) {
	std::string folded = name;
	for (auto &c : folded) {
		if (c >= 'A' && c <= 'Z') {
			c = static_cast<char>(c - 'A' + 'a');
		}
	}
	return folded;
}

namespace {

class Walker {
public:
	explicit Walker(AstWalk &out) : out_(out) {
	}

	//! `nested`: any node but the statement's own (a CTE body, a subquery).
	void Node(QueryNode &node, bool nested) {
		// A CTE is visible to the CTEs defined after it and to the node's body (a recursive one also to
		// itself, which the walk refuses anyway), the way DuckDB binds them in order.
		scopes_.emplace_back();
		for (auto &entry : node.cte_map.map) {
			auto name = FoldIdentifier(entry.first.GetIdentifierName());
			auto id = next_cte_++;
			if (entry.second && entry.second->query_node) {
				if (entry.second->query_node->type == QueryNodeType::RECURSIVE_CTE_NODE) {
					scopes_.back()[name] = id;
				}
				owners_.push_back(id);
				Node(*entry.second->query_node, true);
				owners_.pop_back();
			}
			scopes_.back()[name] = id;
		}
		switch (node.type) {
		case QueryNodeType::SELECT_NODE: {
			auto &select = node.Cast<SelectNode>();
			if (select.from_table) {
				Ref(select.from_table);
			}
			if (select.where_clause) {
				Expr(*select.where_clause);
			}
			for (auto &expr : select.select_list) {
				Expr(*expr);
			}
			for (auto &expr : select.groups.group_expressions) {
				Expr(*expr);
			}
			if (select.having) {
				Expr(*select.having);
			}
			if (select.qualify) {
				Expr(*select.qualify);
			}
			break;
		}
		case QueryNodeType::SET_OPERATION_NODE:
			out_.set_operation = true;
			for (auto &child : node.Cast<SetOperationNode>().children) {
				Node(*child, true);
			}
			break;
		case QueryNodeType::RECURSIVE_CTE_NODE: {
			out_.recursive_cte = true;
			auto &recursive = node.Cast<RecursiveCTENode>();
			if (recursive.left) {
				Node(*recursive.left, true);
			}
			if (recursive.right) {
				Node(*recursive.right, true);
			}
			break;
		}
		default:
			out_.unknown = true;
			break;
		}
		for (auto &modifier : node.modifiers) {
			// Only the statement's own ORDER BY, LIMIT and DISTINCT are the combine's to apply.
			out_.nested_modifiers = out_.nested_modifiers || nested;
			if (modifier->type == ResultModifierType::ORDER_MODIFIER) {
				for (auto &order : modifier->Cast<OrderModifier>().orders) {
					Expr(*order.expression);
				}
			} else if (modifier->type == ResultModifierType::LIMIT_MODIFIER) {
				auto &limit = modifier->Cast<LimitModifier>();
				if (limit.limit) {
					Expr(*limit.limit);
				}
				if (limit.offset) {
					Expr(*limit.offset);
				}
			}
		}
		scopes_.pop_back();
	}

	//! Whether every CTE the statement defines is read from its main query, directly or through other
	//! CTEs it reads: DuckDB never binds one that is not, so its references have no scan.
	bool EveryCteUsed() const {
		std::set<int> used;
		std::vector<int> pending = {-1};
		while (!pending.empty()) {
			auto owner = pending.back();
			pending.pop_back();
			auto reads = reads_.find(owner);
			if (reads == reads_.end()) {
				continue;
			}
			for (auto id : reads->second) {
				if (used.insert(id).second) {
					pending.push_back(id);
				}
			}
		}
		return static_cast<int>(used.size()) == next_cte_;
	}

private:
	//! True when `ref` names a CTE in scope (the innermost first), noting that the current CTE body,
	//! or the main query, reads it.
	bool IsCte(const BaseTableRef &ref) {
		auto &name = ref.GetQualifiedName();
		if (!name.Catalog().empty() || !name.Schema().empty()) {
			return false;
		}
		auto folded = FoldIdentifier(name.Name().GetIdentifierName());
		for (auto scope = scopes_.rbegin(); scope != scopes_.rend(); ++scope) {
			auto found = scope->find(folded);
			if (found != scope->end()) {
				reads_[owners_.empty() ? -1 : owners_.back()].insert(found->second);
				return true;
			}
		}
		return false;
	}

	void Ref(unique_ptr<TableRef> &slot) {
		auto &ref = *slot;
		switch (ref.type) {
		case TableReferenceType::BASE_TABLE: {
			auto &base = ref.Cast<BaseTableRef>();
			if (IsCte(base)) {
				break;
			}
			auto &name = base.GetQualifiedName();
			out_.refs.push_back(AstRef {&base, &slot, name.Catalog().GetIdentifierName(),
			                            name.Schema().GetIdentifierName(), name.Name().GetIdentifierName()});
			if (base.at_clause) {
				out_.time_travel = true;
			}
			break;
		}
		case TableReferenceType::JOIN: {
			auto &join = ref.Cast<JoinRef>();
			switch (join.ref_type) {
			case JoinRefType::POSITIONAL:
			case JoinRefType::ASOF:
			case JoinRefType::DEPENDENT:
			case JoinRefType::NEAREST:
				out_.positional_or_asof = true;
				break;
			default:
				break;
			}
			if (join.left) {
				Ref(join.left);
			}
			if (join.right) {
				Ref(join.right);
			}
			if (join.condition) {
				Expr(*join.condition);
			}
			break;
		}
		case TableReferenceType::SUBQUERY: {
			auto &subquery = ref.Cast<SubqueryRef>();
			if (subquery.subquery && subquery.subquery->node) {
				Node(*subquery.subquery->node, true);
			}
			break;
		}
		case TableReferenceType::TABLE_FUNCTION:
			out_.table_function = true;
			break;
		case TableReferenceType::EMPTY_FROM:
		case TableReferenceType::EXPRESSION_LIST:
			break;
		default:
			out_.unknown = true;
			break;
		}
	}

	void Expr(ParsedExpression &expr) {
		if (expr.GetExpressionClass() == ExpressionClass::POSITIONAL_REFERENCE) {
			out_.layout_dependent = true;
		}
		if (expr.GetExpressionClass() == ExpressionClass::STAR) {
			auto &star = expr.Cast<StarExpression>();
			if (!star.ExcludeList().empty() || !star.ReplaceList().empty() || !star.RenameList().empty()) {
				out_.layout_dependent = true;
			}
		}
		if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
			auto &subquery = expr.Cast<SubqueryExpression>();
			if (subquery.Subquery() && subquery.Subquery()->node) {
				Node(*subquery.SubqueryMutable()->node, true);
			}
		}
		ParsedExpressionIterator::EnumerateChildren(expr, [&](ParsedExpression &child) { Expr(child); });
	}

	AstWalk &out_;
	//! Per query node, the CTEs it defines, by folded name, to their id.
	std::vector<std::map<std::string, int>> scopes_;
	//! The CTE bodies being walked, innermost last; none: the main query.
	std::vector<int> owners_;
	//! Which CTEs each CTE body (by id; -1 the main query) reads.
	std::map<int, std::set<int>> reads_;
	int next_cte_ = 0;
};

} // namespace

AstWalk WalkSelect(ClientContext &context, const std::string &sql) {
	AstWalk walk;
	Parser parser(context);
	parser.ParseQuery(sql);
	walk.statements = std::move(parser.statements);
	walk.lone_select = walk.statements.size() == 1 && walk.statements[0]->type == StatementType::SELECT_STATEMENT;
	Walker walker(walk);
	for (auto &statement : walk.statements) {
		if (statement->type == StatementType::SELECT_STATEMENT) {
			auto &select = statement->Cast<SelectStatement>();
			if (select.node) {
				walker.Node(*select.node, false);
			}
		}
	}
	walk.unused_cte = !walker.EveryCteUsed();
	return walk;
}

} // namespace qod
