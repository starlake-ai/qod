# QoD on Cloud Run, read-only

Serve one DuckDB file to many readers on [Cloud Run](https://cloud.google.com/run), over Flight SQL
and the REST data edge, with no VM and no database server to run.

The service runs two copies of QoD. Each one builds its own control plane from `bootstrap.yaml` when
it starts, and copies the DuckDB file to its local disk, where its node opens it read-only. The
copies share nothing they write to, so Cloud Run can add or replace one at any time.

To load and change data, use the
[Terraform stack for Cloud Run](https://github.com/starlake-ai/qod-deployment/tree/main/terraform/gcp/cloud-run)
instead: one copy, with DuckLake on Cloud SQL and Cloud Storage.

| File | What it is |
|---|---|
| `service.yaml` | The Cloud Run service: QoD, with HAProxy in front of it on the service's one port |
| `bootstrap.yaml` | The database, the pool, the user, its rights and its access token's hash |
| `start.sh` | Runs in the QoD container: copies the file, completes `bootstrap.yaml`, starts QoD |
| `haproxy.cfg` | Sends gRPC to Flight SQL and `/data/` to the REST data edge, and answers 404 to the rest |

It needs QoD 1.0.0 or later, for the image and for the `qod` command.

## Limits

- **Read-only.** Data, users and tokens change with a new deploy. There is no admin account, and what
  a copy writes, statement history included, is lost when it stops. The audit log goes to Cloud
  Logging.
- **Clients must keep cookies, or send the token on every request.** A session exists on one copy
  only. Cloud Run sends a client back to the same copy by cookie, on a best effort basis.
- **Flight SQL clients must be ready to reconnect.** When their copy stops, at each deploy for one, the
  next query fails with `UNAUTHENTICATED`. A new connection works.
- **To revoke a token, take it out of `bootstrap.yaml` and deploy.** It works until the new version
  takes the traffic.
- **DuckDB clients cannot `ATTACH` to it.** DuckDB's own protocol takes no access token, so it is off.
- **Every start copies the whole file.** It must fit on the disk, and be copied before the startup
  probe gives up. Both are set in `service.yaml`.

## Deploy

You need the `gcloud` CLI, a project with the Cloud Run and Secret Manager APIs enabled, a bucket,
and a DuckDB file that the image's DuckDB can open. Run `CHECKPOINT` on the file before you upload
it, so that nothing is left in a `.wal` file beside it.

```bash
PROJECT_ID=my-project
REGION=europe-west1
BUCKET=my-bucket
SERVICE_ACCOUNT=qod-run@$PROJECT_ID.iam.gserviceaccount.com
```

1. **Upload the data.** `DATA_OBJECT` in `service.yaml` is its path in the bucket.

   ```bash
   gcloud storage cp warehouse.duckdb "gs://$BUCKET/data/warehouse.duckdb"
   ```

2. **Make an access token.** This calls no server, and prints the token once.

   ```bash
   uvx qod@latest manifest token
   ```

   In `bootstrap.yaml`, replace `TOKEN_HASH` with the `tokenHash`, and `TOKEN_EXPIRES_AT` with a
   date and time such as `'2027-06-30T00:00:00Z'`. Keep the token for the client. The file never
   holds it.

3. **Store the three files as secrets.** Cloud Run mounts them as files, one version per deploy.

   ```bash
   gcloud secrets create qod-bootstrap --data-file=bootstrap.yaml --project "$PROJECT_ID"
   gcloud secrets create qod-start     --data-file=start.sh       --project "$PROJECT_ID"
   gcloud secrets create qod-haproxy   --data-file=haproxy.cfg    --project "$PROJECT_ID"
   ```

4. **Create the service's account**, which reads the bucket and these secrets and nothing else.

   ```bash
   gcloud iam service-accounts create qod-run --project "$PROJECT_ID"
   gcloud storage buckets add-iam-policy-binding "gs://$BUCKET" \
     --member="serviceAccount:$SERVICE_ACCOUNT" --role=roles/storage.objectViewer
   for secret in qod-bootstrap qod-start qod-haproxy; do
     gcloud secrets add-iam-policy-binding "$secret" --project "$PROJECT_ID" \
       --member="serviceAccount:$SERVICE_ACCOUNT" --role=roles/secretmanager.secretAccessor
   done
   ```

5. **Deploy.** Replace `SERVICE_ACCOUNT` and `BUCKET` in `service.yaml`, then:

   ```bash
   gcloud run services replace service.yaml --region "$REGION" --project "$PROJECT_ID"
   ```

A copy takes traffic once its node can answer a query (`/ready/nodes`). If `bootstrap.yaml` cannot
be loaded, QoD does not start, the deploy fails and the previous version keeps serving. `gcloud` then
says only that the container did not listen on its port: the reason is in the logs of the `qod`
container.

## Query

Cloud Run lets in only callers with the `roles/run.invoker` role. They prove it with a Google
identity token in `X-Serverless-Authorization`, which leaves `Authorization` to the QoD token.

```bash
URL="$(gcloud run services describe qod --region "$REGION" --project "$PROJECT_ID" --format='value(status.url)')"
QOD_TOKEN=qod_pat_...

curl -H "X-Serverless-Authorization: Bearer $(gcloud auth print-identity-token)" \
     -H "Authorization: Bearer $QOD_TOKEN" \
     "$URL/data/v1/tenant/demo/database/demo_warehouse/schemas/main/tables"
```

Over Flight SQL, with `pip install adbc-driver-flightsql pyarrow`:

```python
import os
from adbc_driver_flightsql import dbapi

HEADER = "adbc.flight.sql.rpc.call_header."
with dbapi.connect(
    "grpc+tls://SERVICE_HOST:443",
    autocommit=True,
    db_kwargs={
        "adbc.flight.sql.authorization_header": "Bearer " + os.environ["QOD_TOKEN"],
        # Keeps the client on one copy.
        "adbc.flight.sql.rpc.with_cookie_middleware": "true",
        HEADER + "x-serverless-authorization": "Bearer " + os.environ["GOOGLE_ID_TOKEN"],
        HEADER + "tenant": "demo",
        HEADER + "pool": "web",
    },
) as conn, conn.cursor() as cur:
    cur.execute("SELECT count(*) FROM my_table")
    print(cur.fetchone())
```

To open the service to callers without a Google account, give `allUsers` the `roles/run.invoker`
role. The QoD token is then the only check, and QoD does not limit how often a client calls: put a
load balancer with a rate limit in front of it.

## Change something

Cloud Run starts the new copies, moves the traffic to them, then stops the old ones.

- **New data:** upload the file under a new name, set `DATA_OBJECT` to it, and deploy (step 5). A new
  name keeps all copies of a version on the same data.
- **Users, rights, tokens:** edit `bootstrap.yaml` and add a version of its secret. Set the
  secret's `key` in `service.yaml` to the new version's number, and deploy.

  ```bash
  gcloud secrets versions add qod-bootstrap --data-file=bootstrap.yaml --project "$PROJECT_ID"
  ```

  To replace a token, first add the new one next to the old one and deploy. Take the old one out once
  every client uses the new one: it stops working as soon as that deploy takes the traffic.

- **QoD itself:** change the image's tag in `service.yaml`, and deploy.

## Size it

- **Disk:** the `data` volume holds the file and a small control plane, the `spill` volume what a
  query cannot keep in memory. Together they may take 10 GiB per copy, unless Google raises your
  quota. Keep `max_temp_directory_size` in `bootstrap.yaml` below the `spill` volume's size.
- **Memory:** the QoD container's limit covers the Java heap (`-Xmx2g`), the node (`memory` in
  `bootstrap.yaml`) and about 1 GiB more. Anything written outside the two volumes counts as memory
  too.
- **Copies:** `manualInstanceCount`. Copies run, and are billed, all the time.

## Thanks

[ak-workit](https://github.com/ak-workit) worked out this setup, ran it on Cloud Run and shared the
files it comes from ([#596](https://github.com/starlake-ai/qod/issues/596)).
