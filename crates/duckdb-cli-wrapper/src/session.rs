use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};

use duckdb_util::{
    install_and_load_sql, quote_ident, sql_literal, validate_no_control_chars, CachePolicy,
    DuckDbSecret, ExtensionSpec, ObjectStorageMount, QuackAttachConfig, QuackServeConfig,
    QuackServeInfo, RemoteAttachConfig,
};

use crate::error::{Error, Result};

static SENTINEL_SEQ: AtomicU64 = AtomicU64::new(1);

/// Configuration for spawning a managed `DuckdbSession` backed by an installed `duckdb` CLI binary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DuckdbSessionConfig {
    /// Path to the `duckdb` executable (defaults to `"duckdb"` resolved via `PATH`).
    pub duckdb_bin: PathBuf,
    /// Optional local database file path (`None` opens an in-memory database).
    pub database: Option<PathBuf>,
    /// Optional custom DuckDB extension directory (applied via `SET extension_directories`).
    pub extension_directory: Option<PathBuf>,
    /// Optional DuckDB `temp_directory` for spilling.
    pub temp_directory: Option<PathBuf>,
    /// Optional DuckDB `memory_limit` (e.g. `"2GB"`).
    pub memory_limit: Option<String>,
    /// Optional DuckDB `threads` count.
    pub threads: Option<usize>,
    /// Extra CLI flags passed to `duckdb` before the database path.
    pub extra_args: Vec<String>,
}

impl Default for DuckdbSessionConfig {
    fn default() -> Self {
        Self {
            duckdb_bin: PathBuf::from("duckdb"),
            database: None,
            extension_directory: None,
            temp_directory: None,
            memory_limit: None,
            threads: None,
            extra_args: Vec::new(),
        }
    }
}

impl DuckdbSessionConfig {
    pub fn duckdb_bin(mut self, bin: impl Into<PathBuf>) -> Self {
        self.duckdb_bin = bin.into();
        self
    }

    pub fn database(mut self, path: impl Into<PathBuf>) -> Self {
        self.database = Some(path.into());
        self
    }

    pub fn extension_directory(mut self, dir: impl Into<PathBuf>) -> Self {
        self.extension_directory = Some(dir.into());
        self
    }

    pub fn temp_directory(mut self, dir: impl Into<PathBuf>) -> Self {
        self.temp_directory = Some(dir.into());
        self
    }

    pub fn memory_limit(mut self, limit: impl Into<String>) -> Self {
        self.memory_limit = Some(limit.into());
        self
    }

    pub fn threads(mut self, threads: usize) -> Self {
        self.threads = Some(threads);
        self
    }

    pub fn extra_arg(mut self, arg: impl Into<String>) -> Self {
        self.extra_args.push(arg.into());
        self
    }
}

/// A managed long-lived DuckDB CLI subprocess session.
///
/// Communicates with `duckdb -no-agent -batch` over `stdin`/`stdout`/`stderr` pipes using
/// synchronized stdout + stderr sentinel framing so both pipes are drained concurrently
/// without deadlocks or stdout/stderr races.
pub struct DuckdbSession {
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    stderr: BufReader<ChildStderr>,
    closed: bool,
}

impl DuckdbSession {
    /// Spawn a new managed DuckDB CLI session and apply initial session settings.
    pub fn spawn(config: &DuckdbSessionConfig) -> Result<Self> {
        let mut cmd = Command::new(&config.duckdb_bin);
        cmd.arg("-no-agent").arg("-batch");
        for arg in &config.extra_args {
            cmd.arg(arg);
        }
        if let Some(db) = &config.database {
            cmd.arg(db);
        }

        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        let mut child = cmd
            .spawn()
            .map_err(|source| Error::spawn(&config.duckdb_bin, source))?;

        let stdin = child.stdin.take().ok_or_else(|| {
            Error::from(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "failed to open duckdb stdin pipe",
            ))
        })?;
        let stdout = child.stdout.take().ok_or_else(|| {
            Error::from(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "failed to open duckdb stdout pipe",
            ))
        })?;
        let stderr = child.stderr.take().ok_or_else(|| {
            Error::from(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "failed to open duckdb stderr pipe",
            ))
        })?;

        let mut session = Self {
            child,
            stdin: Some(stdin),
            stdout: BufReader::new(stdout),
            stderr: BufReader::new(stderr),
            closed: false,
        };

        // Switch CLI output format to JSON for deterministic structured parsing.
        session.run_dot_command(".mode json")?;

        if let Some(ext_dir) = &config.extension_directory {
            let s = ext_dir
                .to_str()
                .ok_or_else(|| Error::invalid_config("extension_directory must be valid UTF-8"))?;
            validate_no_control_chars(s, "extension_directory")?;
            session.execute(&format!(
                "SET extension_directories = [{}];",
                sql_literal(s)
            ))?;
        }

        if let Some(tmp_dir) = &config.temp_directory {
            let s = tmp_dir
                .to_str()
                .ok_or_else(|| Error::invalid_config("temp_directory must be valid UTF-8"))?;
            validate_no_control_chars(s, "temp_directory")?;
            session.execute(&format!("SET temp_directory = {};", sql_literal(s)))?;
        }

        if let Some(mem_limit) = &config.memory_limit {
            validate_no_control_chars(mem_limit, "memory_limit")?;
            session.execute(&format!("SET memory_limit = {};", sql_literal(mem_limit)))?;
        }

        if let Some(threads) = config.threads {
            if threads == 0 {
                return Err(Error::invalid_config("threads must be >= 1"));
            }
            session.execute(&format!("SET threads = {threads};"))?;
        }

        Ok(session)
    }

    /// Execute one or more SQL statements and discard any returned rows.
    pub fn execute(&mut self, sql: &str) -> Result<()> {
        let _ = self.query_raw(sql)?;
        Ok(())
    }

    /// Execute a SQL statement and parse the JSON rows returned by DuckDB CLI.
    pub fn query_json(&mut self, sql: &str) -> Result<Vec<serde_json::Value>> {
        let raw = self.query_raw(sql)?;
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Ok(Vec::new());
        }
        serde_json::from_str::<Vec<serde_json::Value>>(trimmed).map_err(Error::json)
    }

    /// Execute a SQL statement and return the raw stdout payload (in `.mode json`).
    pub fn query_raw(&mut self, sql: &str) -> Result<String> {
        let normalized = normalize_sql(sql);
        if normalized.is_empty() {
            return Ok(String::new());
        }
        self.run_framed(&normalized)
    }

    /// Install (if configured) and load a DuckDB extension.
    pub fn load_extension(&mut self, spec: &ExtensionSpec) -> Result<()> {
        let sql = install_and_load_sql(spec)?;
        self.execute(&sql)
    }

    /// Register any [`DuckDbSecret`] (e.g. `S3SecretConfig` or a user-defined secret).
    pub fn configure_secret(&mut self, secret: &impl DuckDbSecret) -> Result<()> {
        let sql = secret.to_sql()?;
        // Omit raw secret SQL from errors so credentials cannot leak into logs.
        self.execute(&sql)
            .map_err(|_| Error::sql("failed to create duckdb secret"))
    }

    /// Configure `cache_httpfs` according to `policy`.
    pub fn configure_cache_httpfs(
        &mut self,
        policy: &CachePolicy,
        default_directory: &Path,
    ) -> Result<()> {
        policy.validate()?;
        if let CachePolicy::OnDisk { directory, .. } = policy {
            let dir = directory.as_deref().unwrap_or(default_directory);
            std::fs::create_dir_all(dir)?;
        }
        let sql = policy.to_sql(default_directory)?;
        self.execute(&sql)
    }

    /// Configure `duckdb_objfs_*` settings and attach a `duckdb_objfs://` database.
    pub fn mount_object_storage(
        &mut self,
        mount: &ObjectStorageMount,
        read_only: bool,
    ) -> Result<()> {
        let sql = mount.setup_sql(read_only)?;
        self.execute(&sql)
    }

    /// Attach an external local or remote DuckDB database.
    pub fn attach_remote(&mut self, config: &RemoteAttachConfig) -> Result<()> {
        let sql = config.attach_sql()?;
        self.execute(&sql)
    }

    /// Execute `CHECKPOINT <alias>;` against an attached database.
    pub fn checkpoint(&mut self, alias: &str) -> Result<()> {
        self.execute(&format!("CHECKPOINT {};", quote_ident(alias)))
    }

    /// Execute `DETACH <alias>;` against an attached database.
    ///
    /// If `<alias>` is currently the default database (`USE`), switches to `memory` first
    /// so DuckDB allows detaching it cleanly.
    pub fn detach_database(&mut self, alias: &str) -> Result<()> {
        let ident = quote_ident(alias);
        let rows = self.query_json("SELECT current_database() AS db")?;
        if rows
            .first()
            .and_then(|r| r.get("db"))
            .and_then(|v| v.as_str())
            == Some(alias)
            && alias != "memory"
        {
            self.execute("USE memory;")?;
        }
        self.execute(&format!("DETACH {ident};"))
    }

    /// Start a `quack` server inside this DuckDB session.
    pub fn serve_quack(&mut self, cfg: &QuackServeConfig) -> Result<QuackServeInfo> {
        let stmt = cfg.serve_sql()?;
        let rows = self
            .query_json(&stmt)
            .map_err(|_| Error::sql("failed to start quack server"))?;
        let first = rows.first();
        let listen_uri = first
            .and_then(|v| v.get("listen_uri"))
            .and_then(|v| v.as_str())
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| cfg.listen_uri.clone());
        let http_url = first
            .and_then(|v| v.get("http_url"))
            .and_then(|v| v.as_str())
            .map(ToOwned::to_owned);
        Ok(QuackServeInfo {
            listen_uri,
            http_url,
        })
    }

    /// Stop a running `quack` server by listen URI.
    pub fn stop_quack(&mut self, listen_uri: &str) -> Result<()> {
        let stmt = format!("CALL quack_stop({});", sql_literal(listen_uri));
        self.execute(&stmt)
    }

    /// Attach (and optionally `CONNECT`) to a remote `quack` server.
    pub fn attach_quack(&mut self, cfg: &QuackAttachConfig) -> Result<()> {
        let sql = cfg.attach_sql()?;
        self.execute(&sql)
            .map_err(|_| Error::sql("failed to attach quack remote"))
    }

    /// Return the OS process ID of the underlying `duckdb` child process.
    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    /// Non-blocking check for whether the underlying `duckdb` child process has exited.
    pub fn try_wait(&mut self) -> Result<Option<std::process::ExitStatus>> {
        if self.closed {
            return Ok(None);
        }
        let status = self.child.try_wait()?;
        if status.is_some() {
            self.closed = true;
        }
        Ok(status)
    }

    /// Return `true` if the underlying `duckdb` child process is still running.
    pub fn is_alive(&mut self) -> bool {
        if self.closed {
            return false;
        }
        match self.child.try_wait() {
            Ok(None) => true,
            Ok(Some(_)) | Err(_) => {
                self.closed = true;
                false
            }
        }
    }

    /// Gracefully exit the `duckdb` CLI session and wait for the subprocess to terminate.
    pub fn shutdown(mut self) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        if let Some(mut stdin) = self.stdin.take() {
            let _ = writeln!(stdin, ".exit");
            let _ = stdin.flush();
            drop(stdin);
        }
        let _ = self.child.wait()?;
        Ok(())
    }

    fn run_dot_command(&mut self, dot_cmd: &str) -> Result<()> {
        self.run_framed(dot_cmd).map(|_| ())
    }

    fn run_framed(&mut self, payload: &str) -> Result<String> {
        if self.closed {
            return Err(Error::closed());
        }

        let seq = SENTINEL_SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let out_sentinel = format!("__DUCKDB_CLI_OUT_{pid}_{seq}__");
        let err_sentinel = format!("__DUCKDB_CLI_ERR_{pid}_{seq}__");

        {
            let stdin = self.stdin.as_mut().ok_or_else(Error::closed)?;
            writeln!(stdin, "{payload}")?;
            writeln!(stdin, ".output stderr")?;
            writeln!(stdin, ".print {err_sentinel}")?;
            writeln!(stdin, ".output stdout")?;
            writeln!(stdin, ".print {out_sentinel}")?;
            stdin.flush()?;
        }

        let (out_res, err_res) = std::thread::scope(|s| {
            let out_handle = s.spawn(|| read_until_sentinel(&mut self.stdout, &out_sentinel));
            let err_handle = s.spawn(|| read_until_sentinel(&mut self.stderr, &err_sentinel));
            (
                out_handle.join().expect("stdout reader thread panicked"),
                err_handle.join().expect("stderr reader thread panicked"),
            )
        });

        let (out_buf, out_eof) = out_res?;
        let (err_buf, err_eof) = err_res?;

        if out_eof || err_eof {
            self.closed = true;
            let status = self.child.wait().ok().and_then(|s| s.code());
            return Err(Error::process_exited(status, err_buf.trim()));
        }

        let err_trimmed = err_buf.trim();
        if !err_trimmed.is_empty() {
            return Err(Error::sql(err_trimmed));
        }

        Ok(out_buf)
    }
}

impl Drop for DuckdbSession {
    fn drop(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        if let Some(mut stdin) = self.stdin.take() {
            let _ = writeln!(stdin, ".exit");
            let _ = stdin.flush();
            drop(stdin);
        }
        if let Ok(None) = self.child.try_wait() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn normalize_sql(sql: &str) -> String {
    let trimmed = sql.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if trimmed.ends_with(';') || trimmed.starts_with('.') {
        trimmed.to_string()
    } else {
        format!("{trimmed};")
    }
}

fn read_until_sentinel<R: BufRead>(reader: &mut R, sentinel: &str) -> Result<(String, bool)> {
    let mut output = String::new();
    let mut line = String::new();
    loop {
        line.clear();
        let n = reader.read_line(&mut line)?;
        if n == 0 {
            return Ok((output, true));
        }
        let stripped = line.trim_end_matches(&['\r', '\n'][..]);
        if stripped == sentinel {
            return Ok((output, false));
        }
        output.push_str(&line);
    }
}
