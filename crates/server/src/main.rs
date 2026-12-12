use clap::Parser;
use duckdb_objserver::config::{CliArgs, ServerConfig};
use duckdb_objserver::runner;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = CliArgs::parse();
    let cfg = ServerConfig::from_cli(cli)?;

    tracing_subscriber::fmt()
        .with_max_level(cfg.log_level)
        .init();

    runner::run(cfg).await
}
