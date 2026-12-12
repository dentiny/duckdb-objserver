use std::io;

use clap::Parser;
use duckdb_objclient::config::{CliArgs, ClientCommand, ClientConfig};
use duckdb_objclient::QuackClient;

fn main() -> anyhow::Result<()> {
    let mut cli = CliArgs::parse();
    let command = cli.command.take();
    let sql = cli.query.resolve_sql()?;
    let cfg = ClientConfig::from_cli(cli)?;

    tracing_subscriber::fmt()
        .with_writer(io::stderr)
        .with_max_level(cfg.log_level)
        .init();

    let mut client = QuackClient::connect(&cfg)?;

    let rows = match command {
        Some(ClientCommand::SchemaEvolve(args)) => {
            let req = args.into_request()?;
            client.schema_evolve(&req)?
        }
        Some(ClientCommand::SchemaRollback(args)) => {
            let req = args.into_request();
            client.schema_rollback(&req)?
        }
        None => {
            let query = sql.as_deref().unwrap_or("SELECT 1 AS ok");
            client.query_json(query)?
        }
    };

    println!("{}", serde_json::to_string_pretty(&rows)?);

    client.close()
}
