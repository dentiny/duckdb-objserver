# duckdb-objserver

A single-pod Kubernetes DuckDB server backed by S3-compatible object storage ([`duckdb_object_storage`](https://github.com/dentiny/duckdb-opendal-filesystem) / SlateDB) and exposed inside the cluster over DuckDB's `quack` remote protocol.

## Architecture

- **Single-writer server (`duckdb-objserver`)**: Runs a managed `duckdb` CLI (`v2.0.1`) subprocess — no C++ FFI bindings — serving concurrent clients over `quack_serve` (default port `9494`, plain HTTP inside a cluster-internal `ClusterIP` `Service`).
- **Object-storage persistence**: Mounts a native DuckDB database on `duckdb_objfs://` (S3, local directory, or memory) with optional SlateDB Foyer caches and optional `cache_httpfs` caching policy.
- **Pure CLI configuration**: All server and client options are passed directly as subsystem-grouped CLI flags (`DuckDB`, `Quack`, `Object Storage`, `S3 Backend`, `Cache HTTPFS`, `Observability`). Secrets can be read from mounted files via `--*-file` flags.
- **Safe K8s lifecycle**: `replicas: 1` with `strategy.type: Recreate` and graceful `SIGINT`/`SIGTERM` shutdown (`quack_stop` → `CHECKPOINT` → `DETACH` → `.exit`) so SlateDB flushes and releases its manifest fence before a replacement pod starts.
- **Observability**: Optionally exposes an admin HTTP listener (`--admin-listen-addr`) serving `/healthz` and `/metrics` (`duckdb_objfs_cache_stats()`, `duckdb_objfs_io_stats()`).
- **Versioned schema management**: Pre-loads [`duck_schema`](https://github.com/dentiny/duckdb_schema_management) on the server with `schema-evolve` and `schema-rollback` subcommands in `duckdb-objclient`.

## Workspace Layout

| Crate | Package | Purpose |
| --- | --- | --- |
| `crates/duckdb-cli-wrapper` | `duckdb-cli-wrapper` | Managed long-lived `duckdb -no-agent -batch` subprocess wrapper with synchronized stdout/stderr sentinel framing and version compatibility helpers. |
| `crates/server` | `duckdb-objserver` | Server CLI, lifecycle runner, admin `/healthz` & `/metrics` HTTP server, periodic `CHECKPOINT`, and E2E tests. |
| `crates/client` | `duckdb-objclient` | Sync (`QuackClient`) and pooled Tokio async (`AsyncQuackClient`) client library + CLI for parameterized queries (`params!`), typed deserialization (`query_as` / `query_optional`), transactions (`with_transaction`), and `duck_schema` migrations. |

## Local Quickstart

Prerequisites: Rust toolchain and `duckdb` CLI `v2.0.1` with extensions installed (`cache_httpfs`, `duck_schema`, `duckdb_object_storage`, `quack`).

### 1. Start the server (local backend)

```bash
cargo run -p duckdb-objserver -- \
  --objfs-backend local \
  --objfs-local-root /tmp/duckdb-objfs \
  --objfs-db-name main.db \
  --objfs-db-alias objdb \
  --quack-listen-uri quack:127.0.0.1:9494 \
  --quack-allow-other-hostname false \
  --quack-token dev-token \
  --admin-listen-addr 127.0.0.1:9495
```

Check health and metrics:

```bash
curl -s http://127.0.0.1:9495/healthz | jq
curl -s http://127.0.0.1:9495/metrics | jq
```

### 2. Query with `duckdb-objclient`

```bash
# Connectivity ping (default when --sql / --sql-file are omitted)
cargo run -p duckdb-objclient -- \
  --quack-endpoint quack:127.0.0.1:9494 \
  --quack-token dev-token

# Run SQL against the persisted object-storage database
cargo run -p duckdb-objclient -- \
  --quack-endpoint quack:127.0.0.1:9494 \
  --quack-token dev-token \
  --sql "CREATE TABLE objdb.main.events (id INT, msg VARCHAR); INSERT INTO objdb.main.events VALUES (1, 'hello'); SELECT * FROM objdb.main.events;"
```

### 3. Schema evolution (`duck_schema`)

```bash
cargo run -p duckdb-objclient -- \
  --quack-endpoint quack:127.0.0.1:9494 \
  --quack-token dev-token \
  schema-evolve \
  --catalog objdb \
  --table users \
  --roll-forward-sql "CREATE TABLE users (id INTEGER);" \
  --rollback-sql "DROP TABLE users;" \
  --description "initial users table"

cargo run -p duckdb-objclient -- \
  --quack-endpoint quack:127.0.0.1:9494 \
  --quack-token dev-token \
  schema-rollback \
  --catalog objdb \
  --table users \
  --steps 1
```

### 4. Rust Client Library (`AsyncQuackClient`)

`duckdb-objclient` provides a pooled Tokio client (`AsyncQuackClient`) with DuckDB-native parameterized queries (`PREPARE`/`EXECUTE`/`DEALLOCATE`), typed `serde` row deserialization, and pinned-session transactions:

```rust
use duckdb_objclient::{params, AsyncQuackClient, ClientConfig, ConnectionMode, QuackPoolConfig};
use serde::Deserialize;

#[derive(Deserialize)]
struct Event {
    id: i64,
    msg: String,
}

let pool = AsyncQuackClient::connect_with_pool(
    client_cfg,
    QuackPoolConfig::default()
        .with_max_size(4)
        .with_connection_mode(ConnectionMode::Eager),
)
.await?;

// Parameterized write + single-row typed lookup
pool.execute_params(
    "INSERT INTO objdb.main.events VALUES ($1, $2);",
    params![1_i64, "hello"],
)
.await?;

let event: Option<Event> = pool
    .query_optional_params(
        "SELECT id, msg FROM objdb.main.events WHERE id = $1;",
        params![1_i64],
    )
    .await?;

// Multi-statement transaction on a single pinned session (auto-COMMIT / auto-ROLLBACK)
pool.with_transaction(|tx| {
    let p = params![2_i64, "atomic"];
    tx.execute_params("INSERT INTO objdb.main.events VALUES ($1, $2);", &p)?;
    Ok(())
})
.await?;
```

### 5. Run end-to-end tests

```bash
cargo test --workspace
```

## Local S3 Testing with RustFS

`deploy/local/docker-compose.yaml` builds the multi-stage image (`deploy/docker/Dockerfile`) and boots a local [RustFS](https://github.com/rustfs/rustfs) S3-compatible server (`rustfs/rustfs:latest`):

```bash
docker compose -f deploy/local/docker-compose.yaml up --build
```

- RustFS S3 API: `http://localhost:9000` (Console: `http://localhost:9001`, credentials `rustfsadmin`/`rustfsadmin`)
- `duckdb-objserver` Quack endpoint: `quack:127.0.0.1:9494` (token `local-dev-token`)

## Kubernetes Deployment

Manifests live under `deploy/k8s/` and are structured for Kustomize:

1. Create the secret from `deploy/k8s/secret.example.yaml` (do not commit real credentials).
2. Update the image tag and `--s3-bucket` / `--s3-region` args in `deploy/k8s/deployment.yaml`.
3. Apply:

```bash
kubectl apply -k deploy/k8s
```

Key deployment invariants:
- `replicas: 1` and `strategy.type: Recreate` prevent concurrent writers from fencing SlateDB's manifest.
- `Service` is `ClusterIP` only (no Ingress/LoadBalancer); `NetworkPolicy` restricts port `9494` to pods labeled `duckdb-objserver/client: "true"`.
- `readinessProbe` and `livenessProbe` hit `GET /healthz` on the `admin` port (`9495`).
- `emptyDir` volumes provide local scratch space for DuckDB spilling (`/tmp/duckdb`) and SlateDB's persistent SST cache (`/var/cache/duckdb-objfs`).
