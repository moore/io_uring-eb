mod admission;
mod client;
mod fixture;
mod lsm;
mod net;
mod server;
mod transfer;
mod wire;

use anyhow::Result;
use clap::{Parser, Subcommand};
use std::path::PathBuf;

#[derive(Parser)]
#[command(about = "Read-only io_uring key-value server with adaptive admission")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Fetch a numeric fixture key or a byte key in hex.
    Get(client::Get),
    /// Run verified GETs or preview application demand and emit JSON lines.
    Bench(client::Bench),
    /// Serve TCP GETs. An LSM file requires an explicit table policy.
    Serve(server::Config),
    /// Build a single immutable file of sorted runs, newest first.
    LsmBuild(lsm::Build),
    /// Generate a new directory of immutable test records, with keys 0..records.
    Build {
        dir: PathBuf,
        #[arg(long, default_value_t = 4096)]
        records: u64,
        #[arg(long, default_value_t = 4096)]
        bytes: u32,
    },
}

fn main() -> Result<()> {
    let cli = Cli::try_parse().unwrap_or_else(|mut error| {
        use clap::error::{ContextKind, ContextValue, ErrorKind};
        if error.kind() == ErrorKind::UnknownArgument
            && std::env::args_os().nth(1).is_some_and(|s| s == "serve")
            && let Some(ContextValue::String(arg)) = error.get(ContextKind::InvalidArg)
            && matches!(
                arg.as_str(),
                "--initial-limit"
                    | "--write-batch"
                    | "--writers"
                    | "--per-connection"
                    | "--depth"
                    | "--buffers"
                    | "--max-outstanding"
            )
        {
            let tip = format!(
                "remove {arg} from the command. The server now selects this setting automatically."
            );
            let tip = if arg == "--writers" {
                format!("{tip} To pin writers, use --writer-cpus with one CPU ID per writer.")
            } else {
                tip
            };
            error.remove(ContextKind::SuggestedArg);
            error.insert(
                ContextKind::Suggested,
                ContextValue::StyledStrs(vec![tip.into()]),
            );
        }
        if error.kind() == ErrorKind::UnknownArgument
            && let Some(ContextValue::String(arg)) = error.get(ContextKind::InvalidArg)
            && arg == "--lsm-records"
        {
            error.remove(ContextKind::SuggestedArg);
            error.insert(
                ContextKind::Suggested,
                ContextValue::StyledStrs(vec![
                    "record experiments are archived. Select --table-policy warm, mlock or cold."
                        .into(),
                ]),
            );
        }
        error.exit()
    });
    match cli.command {
        Command::Get(cfg) => client::get(cfg),
        Command::Bench(cfg) => client::bench(cfg),
        Command::Serve(cfg) => server::serve(cfg),
        Command::LsmBuild(cfg) => lsm::build(cfg),
        Command::Build {
            dir,
            records,
            bytes,
        } => fixture::build(&dir, records, bytes),
    }
}
