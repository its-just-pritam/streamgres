<p align="center">
  <img src="logo.png" alt="Streamgres logo" width="160">
</p>

<h1 align="center">Streamgres</h1>

A **centralized event-streaming broker** built on **PostgreSQL + TimescaleDB**: a lightweight, developer-friendly alternative to Kafka.

Streamgres provides:

* ⚡ **REST message ingestion**: send a JSON array, get a `202`
* 🔄 **gRPC message streaming** with consumer groups, partition assignment and rebalancing
* 📦 **Topics and partitions**, each partition stored as a TimescaleDB hypertable with time-based retention
* 👥 **Consumer groups** with committed offsets per partition
* 🖥️ **A web console** to create topics, produce, browse messages, consume live and watch lag
* 📈 **Prometheus metrics** and Grafana, out of the box

> Built for simplicity: no client libraries and no heavy configuration. Plug in and stream.

📖 **How it works inside:** the illustrated [documentation](docs/index.html) covers storage, producing, gRPC sessions and rebalancing, the console API, operations and known issues. Open `docs/index.html` in a browser.

---

## Contents

- [Quick start](#-quick-start)
- [Web console](#️-web-console)
- [How it works](#-how-it-works)
- [REST API](#-rest-api)
- [gRPC consumer API](#-grpc-consumer-api)
- [Observability](#-observability)
- [Local development](#-local-development)
- [Known limitations](#-known-limitations)

---

# 🚀 Quick start

> **Before you start**
>
> * This setup is for **local development** only
> * Install **Docker Desktop**
> * Stop any PostgreSQL running locally
> * Make sure ports **3000**, **3001**, **5432**, **8080**, **8081**, **9090** and **9091** are free

```bash
git clone https://github.com/its-just-pritam/streamgres.git
cd streamgres
docker compose up --build -d
```

Wait until TimescaleDB and the broker are healthy (`docker ps`), then open **http://localhost:3001**. The home page there leads to the console at **http://localhost:3001/console**.

| Service | URL | Purpose |
|---|---|---|
| **Web console** | http://localhost:3001/console (home page at `/`) | Create topics, produce, consume, monitor |
| Broker REST API | http://localhost:8080 | Topic, consumer group and ingestion API |
| Broker gRPC | `localhost:9090` | Consumer streaming |
| TimescaleDB | `localhost:5432` | Metadata, partitions and offsets (`postgres` / `password`) |
| pgweb | http://localhost:8081 | Database browser |
| Prometheus | http://localhost:9091 | Metrics scraped from the broker |
| Grafana | http://localhost:3000 | Dashboards (default login `admin` / `admin`) |

A tenant called **`ADMIN`** is created when the database is first initialised. Sign in to the console as `ADMIN` with password **`admin123`** (set by `ADMIN_PASSWORD` in `docker-compose.yml`), or use **Create tenant** on the sign-in page to register your own.

### Stop and clean up

```bash
docker compose down      # stop, keep data
docker compose down -v   # stop and delete all data
```

---

# 🖥️ Web console

The console (`ui/`) is a React app served by nginx. It talks to the broker through `/api`, so no CORS setup is needed. It serves a home page at `/` that introduces Streamgres and links to the console at `/console`, and the documentation at `/docs/`. Old console addresses such as `/topics/orders` redirect to `/console/topics/orders`.

| Page | What you can do |
|---|---|
| **Overview** | Totals for topics, partitions, messages, groups, live sessions and lag. A live ingestion-rate chart. Busiest topics and connected consumers |
| **Topics** | Search topics (including by tag) and create new ones (partitions, retention, cleanup policy, environment, tags, JSON schema, plus an optional starter consumer group) |
| **Topic → Partitions** | Messages per partition (shows key skew), offsets, size on disk and last write for each partition |
| **Topic → Messages** | Browse any partition, newest first or from a given offset, with JSON pretty-printing and headers. Optional tail mode. **Browsing never moves a consumer offset** |
| **Topic → Consumer groups** | Create, inspect, reset and delete groups |
| **Topic → Produce** / **Produce** | Send one message (and see which partition the key maps to), a JSON batch, or generate thousands of test messages from a template |
| **Topic → Configuration** | Topic settings and the raw metadata |
| **Consumer groups** | Every group with state, members, lag per partition, partition owners and heartbeats. **Reset offsets** to earliest, latest or a given offset. Live session table |
| **Live consumer** | Join a consumer group from the browser and watch messages arrive, with auto-ack or manual per-message ack. Open a second tab to watch the partitions rebalance |

Everywhere: sign-in (or create a tenant), an **Account** page to generate the producer client secret, auto-refresh (2s, 5s, 15s or off), light and dark themes, broker health, and **Show curl** on forms to copy the equivalent API call.

---

# 🧠 How it works

![Architecture](streamgres.drawio.png)

**Topics and partitions.** Creating topic `orders` with 3 partitions creates three hypertables: `orders_partition_0`, `orders_partition_1` and `orders_partition_2`, in a schema of the tenant's own (`t_` + the tenant's user id without dashes). Different tenants can use the same topic name. Tables created by older brokers in `public` are moved into their tenant's schema when the broker starts. Each row is one message (`msg_offset`, `timestamp`, `msg_key`, `msg_value`, `msg_headers`). `msg_offset` is a `BIGSERIAL`, so offsets in a partition start at 1 and only grow. Retention is applied by dropping TimescaleDB chunks older than `retentionHours`.

**Producing.** `POST /user/{user}/ingest/{topic}` hashes each message key (SHA-256) to choose its partition, so messages with the same key always land in the same partition, in order. Messages without a key go to a random partition. A batch is written in one transaction.

**Consumer groups and offsets.** A consumer group stores one **committed offset** per partition in `consumer_metadata`. A consumer reads messages after that offset and acknowledges (`ack`) the last offset it processed. **Lag** is the partition's latest offset minus the committed offset.

**Membership and rebalancing.** Consumer instances `join` a group over gRPC. The broker spreads the partitions across the connected instances (partition number modulo instance count) and gives each assignment a **session** ID. Instances send heartbeats (`pulse`) and poll for messages (`listen`) using their sessions. When an instance joins, partitions are reassigned. When one leaves, the group is reset and the others rejoin. Group state lives in the broker's memory.

---

# 📚 REST API

Base URL: `http://localhost:8080`. Replace `{user}` with your tenant id (for example `ADMIN`). Topic names may contain letters, numbers and underscores.

## Authentication

Every `/user/{user}/**` endpoint needs credentials for that same tenant: `401` without them, `403` for another tenant.

| Who | Credential | Accepted on |
|---|---|---|
| Console and API users | Session from `/auth/login`: the `sg_session` HttpOnly cookie, or `Authorization: Bearer <token>` | Every `/user/{user}/**` endpoint, `/tenants`, `/auth/me`, `/auth/client-secret` |
| Producers | `X-Client-Secret: <secret>` | `/user/{user}/ingest/{topic}` and `/user/{user}/test` |
| Producers with an RSA key | Signed request (`X-Tenant-Id`, `X-Timestamp`, `X-Signature`) | `/user/{user}/test` (requests without a body) |
| gRPC consumers | `x-client-secret: <secret>` call metadata (the same secret) | Every `ConsumerStreamingService` call on port 9090. See [gRPC authentication](#grpc-authentication) |

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/auth/register` | `{"tenantId", "password", "publicKeyPem"?}`. Creates the tenant, signs it in and returns its first `clientSecret` (shown once) |
| `POST` | `/auth/login` | `{"tenantId", "password"}`. Sets the session cookie and returns `token` |
| `POST` | `/auth/logout` | Clears the session cookie |
| `GET` | `/auth/me` | The signed-in tenant |
| `POST` | `/auth/client-secret` | Generates a new client secret. The old one stops working at once |

```bash
export STREAMGRES_TOKEN=$(curl -s -X POST http://localhost:8080/auth/login \
  -H 'Content-Type: application/json' -d '{"tenantId": "ADMIN", "password": "admin123"}' | jq -r .token)
```

Passwords are stored as BCrypt hashes, and client secrets as SHA-256 hashes. Sessions last `AUTH_SESSION_HOURS` (default 12) and are signed with `AUTH_JWT_SECRET`. If that is unset, the broker picks a random key on each start, which signs everyone out on restart. The console's **Account** page generates and regenerates the client secret. The seeded `ADMIN` tenant has none until you generate one there. Producers and gRPC consumers share the one secret, so regenerating it means updating both.

The full OpenAPI 3 spec is served by the broker at [`/v3/api-docs`](http://localhost:8080/v3/api-docs) (YAML: [`/v3/api-docs.yaml`](http://localhost:8080/v3/api-docs.yaml)), with an interactive Swagger UI at [`/swagger-ui.html`](http://localhost:8080/swagger-ui.html). A snapshot is checked in at [`broker/openapi.yaml`](broker/openapi.yaml).

## Topics

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/user/{user}/topic/{topic}` | Create a topic |
| `GET` | `/user/{user}/topic/{topic}` | Get topic metadata |
| `GET` | `/user/{user}/topic/list` | List topics |
| `DELETE` | `/user/{user}/topic/{topic}?hard=false` | Delete a topic (see below) |

```bash
curl -X POST http://localhost:8080/user/ADMIN/topic/orders \
  -H "Authorization: Bearer $STREAMGRES_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{
        "partitions": 3,
        "retentionHours": 168,
        "cleanupPolicy": "delete",
        "type": "classic",
        "description": "Order events",
        "tags": ["demo"]
      }'
```

| Field | Default | Notes |
|---|---|---|
| `partitions` | `1` | 1–100. Cannot be changed later |
| `retentionHours` | `168` | Up to 720 |
| `cleanupPolicy` | `delete` | `delete` drops the data when the topic is deleted. `compact` keeps it and archives the topic (its name cannot be reused until a hard delete) |
| `type` | `classic` | Only `classic` is available for now |
| `environment` | `dev` | `dev`, `staging` or `prod` |
| `description`, `ownerTeam`, `tags`, `schemaType`, `schemaDefinition` | – | Stored as metadata only |

`DELETE …?hard=true` always drops the partitions and frees the name.

## Consumer groups

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/user/{user}/topic/{topic}/consumer/{group}` | Create a group (offsets start at 0) |
| `GET` | `/user/{user}/topic/{topic}/consumer/{group}` | Committed offset per partition |
| `GET` | `/user/{user}/topic/{topic}/consumer/list` | List groups on a topic |
| `DELETE` | `/user/{user}/topic/{topic}/consumer/{group}` | Delete a group |

## Ingestion

**POST** `/user/{user}/ingest/{topic}` takes a JSON array and returns `202 Accepted`. Authenticate with the tenant's client secret.

```bash
curl -X POST http://localhost:8080/user/ADMIN/ingest/orders \
  -H "X-Client-Secret: $STREAMGRES_CLIENT_SECRET" \
  -H 'Content-Type: application/json' \
  -d '[
        { "messageKey": "order-1", "message": "{\"status\":\"created\"}", "headers": { "source": "web" } },
        { "messageKey": "order-1", "message": "{\"status\":\"paid\"}", "timestamp": "2026-01-01T10:00:00Z" },
        { "message": "no key: lands on a random partition" }
      ]'
```

| Field | Required | Notes |
|---|---|---|
| `message` | yes | The value, as a string (send JSON as an escaped string) |
| `messageKey` | no | Chooses the partition |
| `headers` | no | String-to-string map |
| `timestamp` | no | ISO-8601 or epoch seconds. Defaults to now |

## Console API

The web console uses these endpoints, and you can call them directly with a session. All of them are read-only except the offset reset and the live consumer.

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/tenants` | List tenants (any signed-in tenant) |
| `GET` | `/user/{user}/overview` | Totals and a summary of every topic |
| `GET` | `/user/{user}/sessions` | Live partition assignments held by the broker |
| `GET` | `/user/{user}/topic/{topic}/stats` | Earliest and latest offset, message count, size and last write for each partition |
| `GET` | `/user/{user}/topic/{topic}/messages?partition=&from=&limit=` | Browse messages without consuming. Without `from`: the newest `limit` messages. Without `partition`: newest across all partitions. `limit` is capped at 500 |
| `GET` | `/user/{user}/topic/{topic}/partition-for?key=` | The partition a key maps to |
| `GET` | `/user/{user}/topic/{topic}/groups` | Every group with state, members and lag per partition |
| `GET` | `/user/{user}/topic/{topic}/consumer/{group}/lag` | One group's lag and assignments |
| `POST` | `/user/{user}/topic/{topic}/consumer/{group}/offsets` | Reset offsets: `{"position": "earliest" \| "latest" \| "offset", "offset": 42, "partition": 0}`. Omit `partition` to reset all. Returns `409` while the group has live members |
| `GET` | `/user/{user}/topic/{topic}/consumer/{group}/live?instanceId=&autoAck=true&pollMs=1000` | Join the group and stream messages as **Server-Sent Events** (`status`, `assignment`, `message`, `error`) |
| `POST` | `/user/{user}/live/ack` | Manual ack for a live consumer: `{"session": "…", "partition": 0, "offset": 12}` |
| `POST` | `/user/{user}/live/{instanceId}/stop` | Stop a live consumer and leave the group |

Try a live consumer from a terminal:

```bash
curl -N -H "Authorization: Bearer $STREAMGRES_TOKEN" 'http://localhost:8080/user/ADMIN/topic/orders/consumer/default/live?instanceId=cli-1'
```

---

# 🔌 gRPC consumer API

The broker serves `ConsumerStreamingService` on port **9090**. The definition is in [`broker/src/main/proto/streamgres.proto`](broker/src/main/proto/streamgres.proto).

| RPC | Type | Purpose |
|---|---|---|
| `join(RpcConsumerMetadata)` | server stream | Join a group. Returns one `PartitionAssignmentMetadata` (partition + `session`) for each partition assigned to this instance |
| `refresh(RpcConsumerMetadata)` | server stream | Get the current assignments again, for example after a rebalance |
| `listen(stream Heartbeat)` | bidirectional | Send `{session}` and receive up to `batch_size` messages (set on `join`) after the committed offset |
| `ack(stream Acknowledgement)` | bidirectional | Commit `{session, partition, offset}` |
| `pulse(Heartbeat)` | unary | Keep a session alive. `connected: false` means rejoin |
| `leave(RpcConsumerMetadata)` | unary | Leave the group (this resets the group, and the other members rejoin) |

`RpcConsumerMetadata` is `{ user, topic, consumer_group, instance_id, timeout, batch_size }`, where `timeout` is the heartbeat timeout in seconds (minimum 300) and `batch_size` is the most messages one `listen` heartbeat returns for this instance: 1 to 100, or 0/unset for 10. It is read on `join` only; a value outside 0–100 is refused with `INVALID_ARGUMENT`.

### gRPC authentication

Send the tenant's client secret (the one producers use) as `x-client-secret` metadata on every call:

```bash
grpcurl -plaintext -import-path broker/src/main/proto -proto streamgres.proto \
  -H "x-client-secret: $STREAMGRES_CLIENT_SECRET" \
  -d '{"user":"ADMIN","topic":"orders","consumer_group":"billing","instance_id":"worker-a","timeout":300}' \
  localhost:9090 ConsumerStreamingService/join
```

* The secret is checked once per call, which for the `listen` and `ack` streams means once per stream, not per message. Lookups are cached in memory, so it adds no database work.
* `join`, `refresh` and `leave` must name the secret's tenant in `user`, or they fail with `PERMISSION_DENIED`. `listen`, `ack` and `pulse` treat another tenant's session as unknown (no messages, `connected: false`).
* A wrong secret always fails with `UNAUTHENTICATED`. Regenerating the secret rejects the old one for new calls at once; streams that are already open continue until they reconnect.

A call **without** a secret depends on `GRPC_AUTH_REQUIRED` (`streamgres.auth.grpc-required`):

| Value | Call without a secret |
|---|---|
| `true` (default) | Rejected with `UNAUTHENTICATED` |
| `false` | Allowed (warn mode). The broker logs a warning per method at most once a minute, with the caller's address, and counts it in `streamgres_grpc_auth_total{result="missing-allowed"}` |

The console's live consumer runs inside the broker as the signed-in tenant and works in both modes.

**Consumer loop:** `join` → for each session, `listen` → process → `ack` the last offset → repeat. If `pulse` or `ack` returns `connected: false`, call `refresh` (or `join` again).

To try it in Postman, create a gRPC request to `localhost:9090`, import the `.proto` file and add `x-client-secret` under **Metadata**:

![gRPC request in Postman](grpc_request.png)

The two Postman collections in this repository (`Streamgres.postman_collection.json` and `Streamgres Publisher REST.postman_collection.json`) cover the REST calls, including bulk publishing.

---

# 📈 Observability

The broker exposes Spring Boot Actuator endpoints at `/actuator/health`, `/actuator/metrics` and `/actuator/prometheus`. Prometheus scrapes it every 5 seconds.

Besides the standard JVM, HTTP and database pool metrics, Streamgres publishes:

| Metric | Tags | Meaning |
|---|---|---|
| `streamgres_messages_ingested_total` | `user`, `topic` | Messages written to partitions |
| `streamgres_messages_delivered_total` | `user`, `topic`, `consumer_group` | Messages sent to consumers (gRPC and live) |
| `streamgres_grpc_auth_total` | `method`, `result` (`ok`, `invalid`, `missing-allowed`, `missing-rejected`) | gRPC consumer calls by client-secret check. `ok` means the secret was valid, even if the call was then denied for naming another tenant |
| `streamgres_consumer_lag_messages` | `user`, `topic`, `consumer_group`, `partition` | Messages a group has not acknowledged on a partition |
| `streamgres_consumer_group_lag_messages` | `user`, `topic`, `consumer_group` | The same, summed over the group's partitions |
| `streamgres_consumer_group_members` | `user`, `topic`, `consumer_group` | Live instances holding the group's partitions |
| `streamgres_consumer_group_rebalancing` | `user`, `topic`, `consumer_group` | 1 while the group rebalances, else 0 |
| `streamgres_topic_messages`, `streamgres_topic_size_bytes`, `streamgres_topic_partitions` | `user`, `topic` | Messages stored, on-disk size and partition count |
| `streamgres_sessions_live` | `user` | Partition assignments with a recent heartbeat |

The gauges (lag, members, sizes, sessions) are recomputed by the broker every 15 seconds (`METRICS_REFRESH_SECONDS`), so scrapes never query the database. They show the same numbers as the console.

### Grafana dashboards

Grafana (http://localhost:3000, default login `admin` / `admin`) starts with the Prometheus data source and five dashboards in a **Streamgres** folder. **Overview** is the home page:

| Dashboard | Answers |
|---|---|
| Overview | Is the broker up, and are messages flowing? Headline numbers, in vs out, lag, latency, memory |
| Throughput | Messages and requests by tenant, topic and group; ingest and gRPC latency; failed calls |
| Consumer lag | Are groups keeping up? Lag per group and partition, lag trend, members, rebalancing |
| Security | gRPC client-secret checks (for moving from warn mode to required), rejected calls, sign-ins |
| Broker runtime | CPU, heap, GC, threads, database pools, executors, logged warnings and errors |

Everything is configured from files in `grafana/`: `provisioning/` holds the data source and the dashboard loader, `dashboards/` holds one JSON file per dashboard. Dashboards loaded from files cannot be saved from Grafana: to change one, edit it in Grafana, use **Export → JSON**, and replace its file. Grafana picks up file changes within 30 seconds.

Prometheus history (kept for 30 days) and Grafana's own data (users, preferences, dashboards made by hand) live in the `prometheus_data` and `grafana_data` volumes, so they survive rebuilds. `docker compose down -v` deletes them.

The database itself can be browsed with pgweb at http://localhost:8081:

![pgweb](data_viewer.png)

---

# 🛠 Local development

**Broker** (Java 21, Spring Boot 3.5). This needs TimescaleDB running, for example via `docker compose up -d datastore`:

```bash
cd broker
DATASTORE_HOST=localhost ./mvnw spring-boot:run
```

**Console** (Node 18+). The Vite dev server forwards `/api` to `http://localhost:8080`; set `BROKER_URL` to point it elsewhere:

```bash
cd ui
npm install
npm run dev          # http://localhost:3001 with hot reload
npm run build        # type-check and production build into ui/dist
```

To rebuild a single service in Docker: `docker compose up --build -d broker` (or `ui`).

```
streamgres/
├── broker/            Spring Boot broker (REST :8080, gRPC :9090)
│   └── src/main/java/com/streamlite/broker/
│       ├── topic/         topic management and ingestion
│       ├── consumer/      consumer groups and the gRPC streaming service
│       ├── partition/     partition tables: builders, ingestion, readers
│       └── platform/      console API: stats, browsing, lag, live SSE consumer
├── ui/                React + Vite console, served by nginx
├── timescaledb/       database bootstrap (init.sql)
├── prometheus/        scrape config
├── grafana/           data source, dashboard loader and dashboards (JSON)
└── docker-compose.yml
```

---

# ⚠️ Known limitations

* **Single broker.** Group membership and sessions are held in memory, so a broker restart drops them. Clients must rejoin, but committed offsets are kept.
* **Priority and distinct topic types** exist in the code but are disabled. Only `classic` topics can be created.
* **Partition count is fixed** at creation, because changing it would remap keys to different partitions.
* **The actuator and OpenAPI endpoints are open**: they need no secret or session.
* **No TLS**: REST (8080) and gRPC (9090) are plain text, so client secrets and session tokens cross the network unencrypted. Don't expose the broker publicly without a TLS-terminating proxy.
* **Sessions are not revocable**: logging out clears the cookie, but a token copied earlier works until it expires. The session cookie is not marked `Secure` because the local setup is plain HTTP. There is no login rate limiting.
* **Leaving a group resets it**: the remaining members get new sessions when they rejoin.
* **`replicationFactor`** is stored but not used.

---

## License

See [LICENSE](LICENSE).
