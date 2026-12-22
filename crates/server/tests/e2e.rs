use std::net::TcpListener;
use std::path::PathBuf;
use std::thread;

use duckdb_cli_wrapper::DuckdbSessionConfig;
use duckdb_objclient::{
    params, AsyncQuackClient, ClientConfig, QuackClient, QuackPoolConfig, SchemaEvolveRequest,
    SchemaMigration, SchemaRollbackRequest, SchemaTarget,
};
use duckdb_objserver::config::ServerConfig;
use duckdb_objserver::runner::ObjServer;
use duckdb_util::{ObjectFsBackend, ObjectStorageMount, QuackAttachConfig, QuackServeConfig};
use serde::Deserialize;
use tempfile::TempDir;
use tracing::Level;

fn pick_free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().expect("local_addr").port()
}

fn build_server_config(port: u16, root: PathBuf, token: &str) -> ServerConfig {
    let mount = ObjectStorageMount::new("e2e.db", ObjectFsBackend::Local { root })
        .with_attach_alias("objdb");
    let quack = QuackServeConfig::new(format!("quack:127.0.0.1:{port}"), token)
        .allow_other_hostname(false)
        .disable_ssl(true);

    ServerConfig {
        log_level: Level::INFO,
        session: DuckdbSessionConfig::default(),
        install_extensions: false,
        admin_listen_addr: None,
        checkpoint_interval: None,
        s3_secret: None,
        cache_httpfs: None,
        mount,
        quack,
        extra_extensions: Vec::new(),
        init_sql: Vec::new(),
        metric_queries: Vec::new(),
    }
}

fn build_client_config(port: u16, token: &str) -> ClientConfig {
    let quack = QuackAttachConfig::new(format!("quack:127.0.0.1:{port}"), token)
        .disable_ssl(true)
        .connect(true);
    ClientConfig {
        log_level: Level::WARN,
        session: DuckdbSessionConfig::default(),
        install_extensions: false,
        quack,
    }
}

#[test]
fn server_client_e2e_concurrency_schema_and_restart_persistence() {
    let tmp = TempDir::new().expect("create tempdir");
    let objfs_root = tmp.path().join("objfs");
    let token = "e2e-secret-token";
    let port = pick_free_port();

    let server_cfg = build_server_config(port, objfs_root.clone(), token);
    let mut server = ObjServer::start(&server_cfg).expect("start ObjServer");

    // 1. Health check and metrics collection on the running server.
    let health = server.health_check().expect("health_check");
    assert_eq!(health["status"], "ok");
    assert_eq!(health["duckdb_version"], server.duckdb_version().as_str());

    let metrics = server.collect_metrics();
    assert!(metrics.get("objfs_cache_stats").is_some());
    assert!(metrics.get("objfs_io_stats").is_some());

    // 2. Wrong token must fail to connect.
    let bad_client_cfg = build_client_config(port, "wrong-token");
    assert!(
        QuackClient::connect(&bad_client_cfg).is_err(),
        "expected wrong token to be rejected"
    );

    // 3. Valid client connects, verifies DuckDB version match, and runs duck_schema evolve/rollback
    //    against the persisted `objdb` catalog.
    let client_cfg = build_client_config(port, token);
    let mut client = QuackClient::connect(&client_cfg).expect("connect QuackClient");
    assert_eq!(client.server_version(), Some(client.client_version()));

    let v1 = SchemaEvolveRequest {
        target_table: "schema_demo".to_owned(),
        catalog_name: Some("objdb".to_owned()),
        schema_name: None,
        roll_forward_sql: "CREATE TABLE schema_demo (id INTEGER);".to_owned(),
        rollback_sql: "DROP TABLE schema_demo;".to_owned(),
        description: Some("create schema_demo".to_owned()),
    };
    let rows = client.schema_evolve(&v1).expect("schema_evolve v1");
    assert_eq!(rows[0]["new_version"], 1);

    let v2 = SchemaEvolveRequest {
        target_table: "schema_demo".to_owned(),
        catalog_name: Some("objdb".to_owned()),
        schema_name: None,
        roll_forward_sql: "ALTER TABLE schema_demo ADD COLUMN note VARCHAR;".to_owned(),
        rollback_sql: "ALTER TABLE schema_demo DROP COLUMN note;".to_owned(),
        description: Some("add note column".to_owned()),
    };
    let rows = client.schema_evolve(&v2).expect("schema_evolve v2");
    assert_eq!(rows[0]["new_version"], 2);

    let rb = SchemaRollbackRequest {
        target_table: "schema_demo".to_owned(),
        catalog_name: Some("objdb".to_owned()),
        schema_name: None,
        steps: Some(1),
    };
    let rows = client.schema_rollback(&rb).expect("schema_rollback");
    assert_eq!(rows[0]["to_version"], 1);

    // 4. Create a persisted table in `objdb` (`duckdb_objfs://`) and write from 4 concurrent clients.
    client
        .execute("CREATE TABLE objdb.main.items (id INTEGER, worker INTEGER);")
        .expect("create objdb.main.items");
    client.close().expect("close initial client");

    const WORKERS: usize = 4;
    const ROWS_PER_WORKER: usize = 5;
    let handles: Vec<_> = (0..WORKERS)
        .map(|worker_id| {
            let cfg = build_client_config(port, token);
            thread::spawn(move || {
                let mut c = QuackClient::connect(&cfg).expect("worker connect");
                for i in 0..ROWS_PER_WORKER {
                    let id = worker_id * 100 + i;
                    c.execute(&format!(
                        "INSERT INTO objdb.main.items VALUES ({id}, {worker_id});"
                    ))
                    .expect("worker insert");
                }
                let res = c
                    .query_json("SELECT COUNT(*) AS cnt FROM objdb.main.items;")
                    .expect("worker count");
                assert!(res[0]["cnt"].as_i64().unwrap_or(0) >= ROWS_PER_WORKER as i64);
                c.close().expect("worker close");
            })
        })
        .collect();
    for h in handles {
        h.join().expect("worker thread panicked");
    }

    // 5. Graceful shutdown (stop_quack -> checkpoint -> detach -> shutdown).
    server.shutdown().expect("graceful server shutdown");

    // 6. Restart a fresh server on the same object-storage root and verify data & schema history persisted.
    let port2 = pick_free_port();
    let server_cfg2 = build_server_config(port2, objfs_root, token);
    let server2 = ObjServer::start(&server_cfg2).expect("restart ObjServer");

    let client_cfg2 = build_client_config(port2, token);
    let mut client2 = QuackClient::connect(&client_cfg2).expect("connect after restart");
    let rows = client2
        .query_json("SELECT COUNT(*) AS cnt FROM objdb.main.items;")
        .expect("query persisted rows");
    assert_eq!(
        rows[0]["cnt"].as_i64(),
        Some((WORKERS * ROWS_PER_WORKER) as i64)
    );
    let ver_rows = client2
        .query_json("SELECT current_version, latest_stored_version FROM duck_schema_version('schema_demo', catalog_name := 'objdb');")
        .expect("query persisted duck_schema_version");
    assert_eq!(ver_rows[0]["current_version"], 1);
    assert_eq!(ver_rows[0]["latest_stored_version"], 2);
    client2.close().expect("close client2");
    server2.shutdown().expect("shutdown server2");
}

#[tokio::test]
async fn async_quack_client_pool_concurrency_and_close() {
    let tmp = TempDir::new().expect("create tempdir");
    let objfs_root = tmp.path().join("objfs");
    let token = "async-pool-secret";
    let port = pick_free_port();

    let server_cfg = build_server_config(port, objfs_root, token);
    let _server = ObjServer::start(&server_cfg).expect("start ObjServer");

    let client_cfg = build_client_config(port, token);
    let pool_cfg = QuackPoolConfig::default().with_max_size(3);
    let client = AsyncQuackClient::connect_with_pool(client_cfg, pool_cfg)
        .await
        .expect("connect AsyncQuackClient");
    assert_eq!(client.idle_count(), 1);

    client.ping().await.expect("ping");
    client
        .execute("CREATE TABLE objdb.main.async_items (id INTEGER, task INTEGER);")
        .await
        .expect("create table");

    // Fan out 6 concurrent tasks over a pool capped at max_size=3.
    const TASKS: usize = 6;
    const ROWS_PER_TASK: usize = 4;
    let mut handles = Vec::with_capacity(TASKS);
    for task_id in 0..TASKS {
        let pool = client.clone();
        handles.push(tokio::spawn(async move {
            for i in 0..ROWS_PER_TASK {
                let id = task_id * 100 + i;
                pool.execute(format!(
                    "INSERT INTO objdb.main.async_items VALUES ({id}, {task_id});"
                ))
                .await
                .expect("async insert");
            }
        }));
    }
    for handle in handles {
        handle.await.expect("async task panicked");
    }

    assert!(client.idle_count() >= 1);
    assert!(client.idle_count() <= 3);

    #[derive(Deserialize)]
    struct CountRow {
        cnt: i64,
    }

    let rows: Vec<CountRow> = client
        .query_as("SELECT COUNT(*) AS cnt FROM objdb.main.async_items;")
        .await
        .expect("query_as async_items");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].cnt, (TASKS * ROWS_PER_TASK) as i64);

    // Type mismatch surfaces a clear deserialization error.
    #[derive(Deserialize)]
    struct WrongRow {
        #[allow(dead_code)]
        missing_col: String,
    }
    assert!(client
        .query_as::<WrongRow>("SELECT COUNT(*) AS cnt FROM objdb.main.async_items;")
        .await
        .is_err());

    // Parameterized queries safely handle quotes, SQL-injection strings, and NULLs.
    client
        .execute("CREATE TABLE objdb.main.notes (id INTEGER, body VARCHAR, meta VARCHAR);")
        .await
        .expect("create notes table");
    let tricky = "o'hara'); DROP TABLE objdb.main.notes; --";
    client
        .execute_params(
            "INSERT INTO objdb.main.notes VALUES ($1, $2, $3);",
            params![1_i64, tricky, None::<&str>],
        )
        .await
        .expect("execute_params insert");

    #[derive(Deserialize)]
    struct NoteRow {
        id: i64,
        body: String,
        meta: Option<String>,
    }
    let notes: Vec<NoteRow> = client
        .query_as_params(
            "SELECT id, body, meta FROM objdb.main.notes WHERE body = $1;",
            params![tricky],
        )
        .await
        .expect("query_as_params");
    assert_eq!(notes.len(), 1);
    assert_eq!(notes[0].id, 1);
    assert_eq!(notes[0].body, tricky);
    assert_eq!(notes[0].meta, None);

    // Multi-statement transactions: commit persists all writes; error rolls back cleanly.
    client
        .with_transaction(|tx| {
            let p1 = params![2_i64, "tx-ok-1", None::<&str>];
            tx.execute_params("INSERT INTO objdb.main.notes VALUES ($1, $2, $3);", &p1)?;
            let p2 = params![3_i64, "tx-ok-2", None::<&str>];
            tx.execute_params("INSERT INTO objdb.main.notes VALUES ($1, $2, $3);", &p2)?;
            Ok(())
        })
        .await
        .expect("committed transaction");

    let tx_err: anyhow::Result<()> = client
        .with_transaction(|tx| {
            let p = params![4_i64, "tx-rolled-back", None::<&str>];
            tx.execute_params("INSERT INTO objdb.main.notes VALUES ($1, $2, $3);", &p)?;
            anyhow::bail!("abort transaction")
        })
        .await;
    assert!(tx_err.is_err());

    let note_counts: Vec<CountRow> = client
        .query_as("SELECT COUNT(*) AS cnt FROM objdb.main.notes;")
        .await
        .expect("count notes after transactions");
    assert_eq!(note_counts[0].cnt, 3);

    // query_optional / query_optional_params: 1 row -> Some, 0 rows -> None, >1 rows -> Err.
    let found: Option<NoteRow> = client
        .query_optional_params(
            "SELECT id, body, meta FROM objdb.main.notes WHERE id = $1;",
            params![2_i64],
        )
        .await
        .expect("query_optional_params hit");
    assert_eq!(found.map(|r| r.body).as_deref(), Some("tx-ok-1"));

    let missing: Option<NoteRow> = client
        .query_optional_params(
            "SELECT id, body, meta FROM objdb.main.notes WHERE id = $1;",
            params![999_i64],
        )
        .await
        .expect("query_optional_params miss");
    assert!(missing.is_none());

    assert!(client
        .query_optional::<NoteRow>("SELECT id, body, meta FROM objdb.main.notes;")
        .await
        .is_err());

    // Graceful close drains idle sessions and rejects subsequent calls.
    client.close().await.expect("close pool");
    assert_eq!(client.idle_count(), 0);
    assert!(client.ping().await.is_err());
    // `_server` shuts down gracefully on drop (stop_quack -> checkpoint -> detach -> exit).
}

#[tokio::test]
async fn async_quack_client_reconnects_after_server_restart() {
    #[derive(Debug, Deserialize)]
    struct CountRow {
        cnt: i64,
    }

    let tmp = TempDir::new().expect("create tempdir");
    let objfs_root = tmp.path().join("objfs");
    let token = "e2e-restart-token";
    let port = pick_free_port();

    let server_cfg = build_server_config(port, objfs_root.clone(), token);
    let server = ObjServer::start(&server_cfg).expect("start ObjServer");

    let client = AsyncQuackClient::connect_with_pool(
        build_client_config(port, token),
        QuackPoolConfig::default().with_max_size(2),
    )
    .await
    .expect("connect AsyncQuackClient");

    client
        .execute("CREATE TABLE objdb.main.restart_items (id INTEGER);")
        .await
        .expect("create table");
    client
        .execute_params(
            "INSERT INTO objdb.main.restart_items VALUES ($1);",
            params![1_i64],
        )
        .await
        .expect("insert row");

    // Restart the server on the same port while warm idle sessions remain in the pool.
    server.shutdown().expect("shutdown ObjServer");
    let _restarted = ObjServer::start(&server_cfg).expect("restart ObjServer");

    // Built-in query method transparently evicts stale sessions and reconnects once.
    let counts: Vec<CountRow> = client
        .query_as_params(
            "SELECT COUNT(*) AS cnt FROM objdb.main.restart_items WHERE id = $1;",
            params![1_i64],
        )
        .await
        .expect("query_as_params after server restart");
    assert_eq!(counts[0].cnt, 1);

    // Restart again and verify `with_client` also transparently reconnects before invoking `op`.
    _restarted.shutdown().expect("shutdown ObjServer again");
    let _restarted2 = ObjServer::start(&server_cfg).expect("restart ObjServer second time");

    let cnt: i64 = client
        .with_client(|c| {
            let rows: Vec<CountRow> =
                c.query_as("SELECT COUNT(*) AS cnt FROM objdb.main.restart_items;")?;
            Ok(rows[0].cnt)
        })
        .await
        .expect("with_client after second server restart");
    assert_eq!(cnt, 1);

    client.close().await.expect("close pool");
}

#[tokio::test]
async fn async_quack_client_session_init_and_on_connect_hook() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    #[derive(Debug, Deserialize)]
    struct DbRow {
        db: String,
    }

    #[derive(Debug, Deserialize)]
    struct MarkerRow {
        v: i64,
    }

    let tmp = TempDir::new().expect("create tempdir");
    let objfs_root = tmp.path().join("objfs");
    let token = "e2e-session-init-token";
    let port = pick_free_port();

    let server_cfg = build_server_config(port, objfs_root.clone(), token);
    let server = ObjServer::start(&server_cfg).expect("start ObjServer");

    let hook_calls = Arc::new(AtomicUsize::new(0));
    let hook_calls_clone = Arc::clone(&hook_calls);

    let pool_cfg = QuackPoolConfig::default()
        .with_max_size(1)
        .with_default_catalog("objdb")
        .with_on_connect(move |c| {
            hook_calls_clone.fetch_add(1, Ordering::SeqCst);
            c.execute("CREATE TEMP TABLE session_marker AS SELECT 42 AS v;")?;
            Ok(())
        });

    let client = AsyncQuackClient::connect_with_pool(build_client_config(port, token), pool_cfg)
        .await
        .expect("connect AsyncQuackClient with session init");

    // Eager mode initialized exactly one session.
    assert_eq!(hook_calls.load(Ordering::SeqCst), 1);

    // Default catalog is already selected via `USE objdb;`.
    let db_row: Option<DbRow> = client
        .query_optional("SELECT current_database() AS db;")
        .await
        .expect("query current_database");
    assert_eq!(db_row.expect("db row").db, "objdb");

    // `on_connect` hook state is present, and reusing the pooled session does not re-run it.
    let marker: Option<MarkerRow> = client
        .query_optional("SELECT v FROM temp.main.session_marker;")
        .await
        .expect("query temp session_marker");
    assert_eq!(marker.expect("marker row").v, 42);
    assert_eq!(hook_calls.load(Ordering::SeqCst), 1);

    // Restarting the server triggers reconnect + automatic re-run of `default_catalog` and `on_connect`.
    server.shutdown().expect("shutdown ObjServer");
    let _restarted = ObjServer::start(&server_cfg).expect("restart ObjServer");

    let db_row_after: Option<DbRow> = client
        .query_optional("SELECT current_database() AS db;")
        .await
        .expect("query current_database after restart");
    assert_eq!(db_row_after.expect("db row after restart").db, "objdb");

    let marker_after: Option<MarkerRow> = client
        .query_optional("SELECT v FROM temp.main.session_marker;")
        .await
        .expect("query temp session_marker after restart");
    assert_eq!(marker_after.expect("marker row after restart").v, 42);
    assert_eq!(hook_calls.load(Ordering::SeqCst), 2);

    client.close().await.expect("close pool");
}

#[tokio::test]
async fn managed_objserver_init_sql_admin_and_graceful_shutdown() {
    use std::net::SocketAddr;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[derive(Debug, Deserialize)]
    struct IdRow {
        id: i64,
    }

    let tmp = TempDir::new().expect("create tempdir");
    let objfs_root = tmp.path().join("objfs");
    let token = "e2e-managed-token";
    let port = pick_free_port();

    let mut server_cfg = build_server_config(port, objfs_root.clone(), token)
        .with_init_sql("CREATE TABLE objdb.main.boot_items (id INTEGER);")
        .with_init_sql("INSERT INTO objdb.main.boot_items VALUES (7);")
        .with_metric_query(
            "boot_items_count",
            "SELECT COUNT(*) AS cnt FROM objdb.main.boot_items;",
        );
    server_cfg.admin_listen_addr = Some("127.0.0.1:0".parse::<SocketAddr>().unwrap());

    let managed = duckdb_objserver::ManagedObjServer::start(server_cfg)
        .await
        .expect("start ManagedObjServer");
    let admin_addr = managed.admin_addr().expect("admin_addr bound");

    async fn http_get_json(addr: SocketAddr, path: &str) -> serde_json::Value {
        let mut stream = tokio::net::TcpStream::connect(addr)
            .await
            .expect("connect admin HTTP");
        let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
        stream
            .write_all(req.as_bytes())
            .await
            .expect("write HTTP request");
        let mut resp = String::new();
        stream
            .read_to_string(&mut resp)
            .await
            .expect("read HTTP response");
        assert!(
            resp.starts_with("HTTP/1.1 200 OK"),
            "unexpected HTTP response for {path}: {resp}"
        );
        let (_, body) = resp.split_once("\r\n\r\n").expect("HTTP header/body split");
        serde_json::from_str(body).expect("valid JSON body")
    }

    // Verify admin `/healthz`, `/metrics` (incl. pluggable `metric_queries`), and `/debug/*`.
    let health = http_get_json(admin_addr, "/healthz").await;
    assert_eq!(health["status"], "ok");

    let metrics = http_get_json(admin_addr, "/metrics").await;
    assert!(metrics["memory"].is_array(), "metrics.memory: {metrics}");
    assert!(
        metrics["quack_active_connections"].is_array(),
        "metrics.quack_active_connections: {metrics}"
    );
    let custom_cnt = &metrics["custom"]["boot_items_count"][0]["cnt"];
    assert!(
        custom_cnt == 1 || custom_cnt == "1",
        "unexpected custom metric: {metrics}"
    );

    let debug_memory = http_get_json(admin_addr, "/debug/memory").await;
    assert!(debug_memory["memory"].is_array());
    assert!(debug_memory["temporary_files"].is_array());

    let debug_exts = http_get_json(admin_addr, "/debug/extensions").await;
    let ext_names: Vec<&str> = debug_exts["extensions"]
        .as_array()
        .expect("extensions array")
        .iter()
        .filter_map(|e| e["extension_name"].as_str())
        .collect();
    assert!(
        ext_names.contains(&"quack") && ext_names.contains(&"duckdb_object_storage"),
        "loaded extensions: {ext_names:?}"
    );

    let debug_dbs = http_get_json(admin_addr, "/debug/databases").await;
    let db_names: Vec<&str> = debug_dbs["databases"]
        .as_array()
        .expect("databases array")
        .iter()
        .filter_map(|d| d["database_name"].as_str())
        .collect();
    assert!(db_names.contains(&"objdb"), "databases: {db_names:?}");

    let debug_conns = http_get_json(admin_addr, "/debug/connections").await;
    assert!(debug_conns["connections"].is_array());

    // Verify `init_sql` already ran before `quack_serve` accepted connections.
    let client = AsyncQuackClient::connect_with_pool(
        build_client_config(port, token),
        QuackPoolConfig::default().with_max_size(1),
    )
    .await
    .expect("connect AsyncQuackClient");
    let row: Option<IdRow> = client
        .query_optional("SELECT id FROM objdb.main.boot_items;")
        .await
        .expect("query boot_items");
    assert_eq!(row.expect("boot_items row").id, 7);

    client.close().await.expect("close client pool");
    managed
        .shutdown()
        .await
        .expect("graceful shutdown ManagedObjServer");
}

#[tokio::test]
async fn async_quack_client_schema_version_and_apply_migrations() {
    static V1: &[SchemaMigration] = &[SchemaMigration {
        version: 1,
        name: "0001_initial",
        roll_forward_sql: "CREATE SCHEMA IF NOT EXISTS custom_ns;\n\
            CREATE TABLE custom_ns.records (\n\
                id INTEGER PRIMARY KEY,\n\
                name VARCHAR NOT NULL\n\
            );\n",
        rollback_sql: "DROP TABLE custom_ns.records;\nDROP SCHEMA IF EXISTS custom_ns;\n",
    }];
    static V2: &[SchemaMigration] = &[
        V1[0],
        SchemaMigration {
            version: 2,
            name: "0002_add_note",
            roll_forward_sql: "ALTER TABLE custom_ns.records ADD COLUMN note VARCHAR;",
            rollback_sql: "ALTER TABLE custom_ns.records DROP COLUMN note;",
        },
    ];

    let tmp = TempDir::new().expect("create tempdir");
    let objfs_root = tmp.path().join("objfs");
    let token = "e2e-migrations-token";
    let port = pick_free_port();

    let server_cfg = build_server_config(port, objfs_root, token);
    let _server = ObjServer::start(&server_cfg).expect("start ObjServer");

    let client = AsyncQuackClient::connect(build_client_config(port, token))
        .await
        .expect("connect AsyncQuackClient");

    let target = SchemaTarget::new("records")
        .with_catalog("objdb")
        .with_schema("custom_ns");

    assert_eq!(
        client
            .schema_version(target.clone())
            .await
            .expect("initial version"),
        0
    );

    // First apply runs v1; re-apply is idempotent.
    assert_eq!(
        client
            .apply_migrations(target.clone(), V1)
            .await
            .expect("apply v1"),
        1
    );
    assert_eq!(
        client
            .schema_version(target.clone())
            .await
            .expect("version after v1"),
        1
    );
    assert_eq!(
        client
            .apply_migrations(target.clone(), V1)
            .await
            .expect("reapply v1"),
        0
    );

    // Evolve to v2, verify applied listing & mismatch rejection, then roll back 1 step.
    assert_eq!(
        client
            .apply_migrations(target.clone(), V2)
            .await
            .expect("apply v2"),
        1
    );
    assert_eq!(
        client
            .schema_version(target.clone())
            .await
            .expect("version after v2"),
        2
    );

    let applied = client
        .list_applied_migrations(target.clone())
        .await
        .expect("list applied migrations");
    assert_eq!(applied.len(), 2);
    assert_eq!(applied[0].version, 1);
    assert_eq!(applied[1].version, 2);
    assert_eq!(applied[1].description.as_deref(), Some("0002_add_note"));

    static TAMPERED_V2: &[SchemaMigration] = &[
        V1[0],
        SchemaMigration {
            version: 2,
            name: "0002_add_note",
            roll_forward_sql: "ALTER TABLE custom_ns.records ADD COLUMN note VARCHAR DEFAULT 'x';",
            rollback_sql: "ALTER TABLE custom_ns.records DROP COLUMN note;",
        },
    ];
    let mismatch = client
        .apply_migrations(target.clone(), TAMPERED_V2)
        .await
        .expect_err("tampered migration must fail mismatch check");
    assert!(
        mismatch.to_string().contains("mismatch"),
        "expected mismatch error, got: {mismatch}"
    );

    client
        .schema_rollback(SchemaRollbackRequest {
            target_table: target.target_table.clone(),
            catalog_name: target.catalog_name.clone(),
            schema_name: target.schema_name.clone(),
            steps: Some(1),
        })
        .await
        .expect("rollback v2");
    assert_eq!(
        client
            .schema_version(target)
            .await
            .expect("version after rollback"),
        1
    );

    client.close().await.expect("close client pool");
}

#[tokio::test]
async fn async_quack_client_timestamp_and_json_roundtrip() {
    use chrono::{DateTime, Utc};
    use serde::Serialize;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct EventRow {
        id: i64,
        #[serde(deserialize_with = "duckdb_objclient::de::deserialize_timestamp")]
        created_at: DateTime<Utc>,
        #[serde(deserialize_with = "duckdb_objclient::de::deserialize_optional_timestamp")]
        finished_at: Option<DateTime<Utc>>,
        #[serde(deserialize_with = "duckdb_objclient::de::deserialize_json")]
        metadata: serde_json::Value,
        #[serde(deserialize_with = "duckdb_objclient::de::deserialize_optional_json")]
        extra: Option<serde_json::Value>,
    }

    let tmp = TempDir::new().expect("create tempdir");
    let objfs_root = tmp.path().join("objfs");
    let token = "e2e-ts-json-token";
    let port = pick_free_port();

    let server_cfg = build_server_config(port, objfs_root, token);
    let _server = ObjServer::start(&server_cfg).expect("start ObjServer");

    let client = AsyncQuackClient::connect(build_client_config(port, token))
        .await
        .expect("connect AsyncQuackClient");

    client
        .execute(
            "CREATE TABLE objdb.main.events (
                id INTEGER PRIMARY KEY,
                created_at TIMESTAMPTZ NOT NULL,
                finished_at TIMESTAMPTZ,
                metadata JSON NOT NULL,
                extra JSON
            );",
        )
        .await
        .expect("create events table");

    let t1 = DateTime::parse_from_rfc3339("2026-12-20T23:15:00.123456Z")
        .unwrap()
        .with_timezone(&Utc);
    let t2 = DateTime::parse_from_rfc3339("2026-12-21T01:02:03Z")
        .unwrap()
        .with_timezone(&Utc);

    client
        .execute_params(
            "INSERT INTO objdb.main.events VALUES ($1, $2, $3, $4, $5);",
            params![
                1_i64,
                t1,
                Some(t2),
                serde_json::json!({"team": "data", "tags": ["a", "b"]}),
                Some(serde_json::json!({"retries": 2})),
            ],
        )
        .await
        .expect("insert event 1");

    client
        .execute_params(
            "INSERT INTO objdb.main.events VALUES ($1, $2, $3, $4, $5);",
            params![
                2_i64,
                t2,
                None::<DateTime<Utc>>,
                serde_json::json!({}),
                None::<serde_json::Value>,
            ],
        )
        .await
        .expect("insert event 2");

    let rows: Vec<EventRow> = client
        .query_as_params(
            "SELECT id, created_at, finished_at, metadata, extra \
             FROM objdb.main.events WHERE created_at >= $1 ORDER BY id;",
            params![t1],
        )
        .await
        .expect("query events directly via query_as_params");

    assert_eq!(
        rows,
        vec![
            EventRow {
                id: 1,
                created_at: t1,
                finished_at: Some(t2),
                metadata: serde_json::json!({"team": "data", "tags": ["a", "b"]}),
                extra: Some(serde_json::json!({"retries": 2})),
            },
            EventRow {
                id: 2,
                created_at: t2,
                finished_at: None,
                metadata: serde_json::json!({}),
                extra: None,
            },
        ]
    );

    // Also verify stringified JSON projections (`CAST(... AS VARCHAR)`) deserialize identically.
    let cast_row: Option<EventRow> = client
        .query_optional_params(
            "SELECT id, created_at, finished_at, \
                    CAST(metadata AS VARCHAR) AS metadata, \
                    CAST(extra AS VARCHAR) AS extra \
             FROM objdb.main.events WHERE id = $1;",
            params![1_i64],
        )
        .await
        .expect("query cast-varchar json row");
    assert_eq!(cast_row.as_ref(), Some(&rows[0]));

    // Verify SqlBuilder dynamic UPDATE + dynamic WHERE/IN against live ObjServer.
    let mut update = duckdb_objclient::SqlBuilder::new("UPDATE objdb.main.events SET ");
    {
        let mut sets = update.separated(", ");
        sets.push("finished_at = ").push_bind_unseparated(t2);
        sets.push("metadata = ")
            .push_bind_unseparated(serde_json::json!({"updated": true}));
    }
    update.push(" WHERE id = ").push_bind(2_i64);
    let (update_sql, update_params) = update.into_parts();
    client
        .execute_params(update_sql, update_params)
        .await
        .expect("dynamic update via SqlBuilder");

    let mut select = duckdb_objclient::SqlBuilder::new(
        "SELECT id, created_at, finished_at, metadata, extra FROM objdb.main.events WHERE id IN (",
    );
    {
        let mut ids = select.separated(", ");
        ids.push_bind(1_i64).push_bind(2_i64);
    }
    select
        .push(") AND finished_at = ")
        .push_bind(t2)
        .push(" ORDER BY id LIMIT ")
        .push_bind(10_i64);
    let (select_sql, select_params) = select.into_parts();
    let updated_rows: Vec<EventRow> = client
        .query_as_params(select_sql, select_params)
        .await
        .expect("dynamic select via SqlBuilder");
    assert_eq!(updated_rows.len(), 2);
    assert_eq!(updated_rows[1].finished_at, Some(t2));
    assert_eq!(
        updated_rows[1].metadata,
        serde_json::json!({"updated": true})
    );

    client.close().await.expect("close client pool");
}

#[tokio::test]
async fn ephemeral_objserver_start_and_restart_persistence() {
    #[derive(Debug, Deserialize)]
    struct Row {
        val: String,
    }

    let mut server = ObjServer::start_ephemeral().expect("start ephemeral ObjServer");
    let client_cfg = ClientConfig {
        log_level: Level::WARN,
        session: DuckdbSessionConfig::default(),
        install_extensions: false,
        quack: server.quack_attach_config(),
    };

    let client = AsyncQuackClient::connect(client_cfg)
        .await
        .expect("connect to ephemeral ObjServer");
    client
        .execute(&format!(
            "CREATE TABLE {}.main.kv (val VARCHAR); INSERT INTO {}.main.kv VALUES ('persisted');",
            server.db_alias(),
            server.db_alias(),
        ))
        .await
        .expect("write before restart");

    server.restart().expect("restart ephemeral ObjServer");

    let row: Option<Row> = client
        .query_optional(&format!("SELECT val FROM {}.main.kv;", server.db_alias()))
        .await
        .expect("query after restart");
    assert_eq!(row.expect("persisted row").val, "persisted");

    client.close().await.expect("close client pool");
}
