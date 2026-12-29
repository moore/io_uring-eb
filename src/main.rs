mod admission;
mod client;
mod fixture;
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
    /// Fetch one numeric fixture key.
    Get(client::Get),
    /// Generate verified GETs as send windows allow and emit JSON lines.
    Bench(client::Bench),
    /// Serve TCP GETs on separate receive, query and write threads.
    Serve(server::Config),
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
            error.remove(ContextKind::SuggestedArg);
            error.insert(
                ContextKind::Suggested,
                ContextValue::StyledStrs(vec![tip.into()]),
            );
        }
        error.exit()
    });
    match cli.command {
        Command::Get(cfg) => client::get(cfg),
        Command::Bench(cfg) => client::bench(cfg),
        Command::Serve(cfg) => server::serve(cfg),
        Command::Build {
            dir,
            records,
            bytes,
        } => fixture::build(&dir, records, bytes),
    }
}
