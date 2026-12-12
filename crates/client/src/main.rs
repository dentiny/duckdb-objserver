use std::io;

use clap::Parser;
use duckdb_objclient::config::{CliArgs, ClientConfig};
use duckdb_objclient::QuackClient;

fn main() -> anyhow::Result<()> {
    let cli = CliArgs::parse();
    let sql = cli.query.resolve_sql()?;
    let cfg = ClientConfig::from_cli(cli)?;

    tracing_subscriber::fmt()
        .with_writer(io::stderr)
        .with_max_level(cfg.log_level)
        .init();

    let mut client = QuackClient::connect(&cfg)?;

    let query = sql.as_deref().unwrap_or("SELECT 1 AS ok");
    let rows = client.query_json(query)?;
    println!("{}", serde_json::to_string_pretty(&rows)?);

    client.close()
}
