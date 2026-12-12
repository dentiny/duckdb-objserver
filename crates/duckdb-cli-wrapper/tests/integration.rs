use duckdb_cli_wrapper::duckdb_util::{
    ExtensionSpec, ObjectFsBackend, ObjectStorageMount, S3Credentials, S3SecretConfig, S3UrlStyle,
};
use duckdb_cli_wrapper::{DuckdbSession, DuckdbSessionConfig, Error};
use serde_json::json;

#[test]
fn basic_ddl_dml_json_and_error_recovery() {
    let mut session = DuckdbSession::spawn(&DuckdbSessionConfig::default()).unwrap();

    session
        .execute("CREATE TABLE items (id INTEGER, name VARCHAR)")
        .unwrap();

    let empty = session.query_json("SELECT * FROM items").unwrap();
    assert!(empty.is_empty());

    session
        .execute("INSERT INTO items VALUES (1, 'alpha'), (2, 'beta')")
        .unwrap();
    let rows = session
        .query_json("SELECT id, name FROM items ORDER BY id")
        .unwrap();
    assert_eq!(
        rows,
        vec![
            json!({"id": 1, "name": "alpha"}),
            json!({"id": 2, "name": "beta"}),
        ]
    );

    let err = session
        .query_json("SELECT * FROM does_not_exist")
        .unwrap_err();
    match err {
        Error::Sql(inner) => {
            assert!(
                inner.message.contains("does_not_exist"),
                "unexpected sql error: {}",
                inner.message
            );
        }
        other => panic!("expected Error::Sql, got {other:?}"),
    }

    let after = session
        .query_json("SELECT count(*) AS cnt FROM items")
        .unwrap();
    assert_eq!(after, vec![json!({"cnt": 2})]);

    session.shutdown().unwrap();
}

#[test]
fn session_config_applies_settings() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = DuckdbSessionConfig::default()
        .temp_directory(tmp.path())
        .memory_limit("512MB")
        .threads(2);

    let mut session = DuckdbSession::spawn(&cfg).unwrap();
    let rows = session
        .query_json("SELECT current_setting('threads') AS threads")
        .unwrap();
    assert_eq!(rows, vec![json!({"threads": 2})]);
    session.shutdown().unwrap();
}

#[test]
fn large_output_does_not_deadlock_pipes() {
    let mut session = DuckdbSession::spawn(&DuckdbSessionConfig::default()).unwrap();
    let rows = session
        .query_json("SELECT i, repeat('x', 32) AS pad FROM range(5000) t(i)")
        .unwrap();
    assert_eq!(rows.len(), 5000);
    assert_eq!(rows[0]["i"], json!(0));
    assert_eq!(rows[4999]["i"], json!(4999));
    session.shutdown().unwrap();
}

#[test]
fn local_object_storage_mount_persists_across_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let objfs_root = tmp.path().join("objfs");

    let mount = ObjectStorageMount::new(
        "main.db",
        ObjectFsBackend::Local {
            root: objfs_root.clone(),
        },
    )
    .with_attach_alias("objdb");

    {
        let mut session = DuckdbSession::spawn(&DuckdbSessionConfig::default()).unwrap();
        if session
            .load_extension(&ExtensionSpec::load_only("duckdb_object_storage"))
            .is_err()
        {
            eprintln!("skipping: duckdb_object_storage extension not installed locally");
            return;
        }
        session.mount_object_storage(&mount, false).unwrap();
        session
            .execute("CREATE TABLE events (id INTEGER, payload VARCHAR)")
            .unwrap();
        session
            .execute("INSERT INTO events VALUES (10, 'hello'), (20, 'world')")
            .unwrap();
        session.checkpoint("objdb").unwrap();
        session.detach_database("objdb").unwrap();
        session.shutdown().unwrap();
    }

    {
        let mut session = DuckdbSession::spawn(&DuckdbSessionConfig::default()).unwrap();
        session
            .load_extension(&ExtensionSpec::load_only("duckdb_object_storage"))
            .unwrap();
        session.mount_object_storage(&mount, false).unwrap();
        let rows = session
            .query_json("SELECT id, payload FROM events ORDER BY id")
            .unwrap();
        assert_eq!(
            rows,
            vec![
                json!({"id": 10, "payload": "hello"}),
                json!({"id": 20, "payload": "world"}),
            ]
        );
        session.shutdown().unwrap();
    }
}

#[test]
fn s3_secret_and_observefs_integration() {
    let mut session = DuckdbSession::spawn(&DuckdbSessionConfig::default()).unwrap();

    if session
        .load_extension(&ExtensionSpec::load_only("cache_httpfs"))
        .is_err()
    {
        eprintln!("skipping: cache_httpfs extension not installed locally");
        return;
    }

    let secret = S3SecretConfig::new("test_minio_secret", "us-east-1")
        .with_endpoint("http://127.0.0.1:9000")
        .with_url_style(S3UrlStyle::Path)
        .with_scope("s3://test-bucket/prefix")
        .with_credentials(S3Credentials::Static {
            access_key_id: "minioadmin".into(),
            secret_access_key: "minioadmin".into(),
            session_token: None,
        });

    session.configure_secret(&secret).unwrap();

    let secrets = session
        .query_json("SELECT name, type FROM duckdb_secrets() WHERE name = 'test_minio_secret'")
        .unwrap();
    assert_eq!(
        secrets,
        vec![json!({"name": "test_minio_secret", "type": "s3"})]
    );

    if session
        .load_extension(&ExtensionSpec::load_only("observefs"))
        .is_ok()
    {
        let profile = session
            .query_json("SELECT observefs_get_profile()")
            .unwrap();
        assert_eq!(profile.len(), 1);
    }

    session.shutdown().unwrap();
}
