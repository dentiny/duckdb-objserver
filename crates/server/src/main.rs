use clap::Parser;
use duckdb_objserver::config::{CliArgs, ServerConfig};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = CliArgs::parse();
    let cfg = ServerConfig::from_cli(cli)?;

    tracing_subscriber::fmt()
        .with_max_level(cfg.log_level)
        .init();

    tracing::info!(
        listen_uri = %cfg.quack.listen_uri,
        mount = %cfg.mount,
        "parsed duckdb-objserver configuration"
    );
    Ok(())
}
