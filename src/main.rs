mod admission;
mod client;
mod fixture;
#[cfg(feature = "lmdb")]
mod lmdb_baseline;
mod net;
mod policy;
mod resp;
mod server;
mod socket_probe;
mod transfer;
mod wire;

use anyhow::Result;
use clap::{Parser, Subcommand, ValueEnum};
use std::path::PathBuf;

#[derive(Parser)]
#[command(about = "Deadline-aware read-only io_uring experiment")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum Preset {
    /// Retirement feedback and the adaptive client for the 2 ms experiment.
    Retire,
}

#[derive(Subcommand)]
enum Command {
    /// Diagnostic memory and TCP control with no deadline policy.
    SocketProbe(socket_probe::Config),
    /// Import the immutable fixture into a new LMDB environment.
    #[cfg(feature = "lmdb")]
    LmdbImport { fixture: PathBuf, dir: PathBuf },
    /// Serve a read-only LMDB snapshot on a private loopback port.
    #[cfg(feature = "lmdb")]
    LmdbServe {
        dir: PathBuf,
        #[arg(long)]
        clients: usize,
        /// Diagnostic only. Add unused monotonic timestamps to each GET.
        #[arg(long, default_value_t = 0)]
        extra_clocks: u8,
    },
    /// Fetch one numeric fixture key.
    Get(client::Get),
    /// Run a verified rate or window sweep and emit JSON lines.
    Bench(client::Bench),
    /// Serve the in-memory index and immutable file over TCP.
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
    match Cli::parse().command {
        Command::SocketProbe(cfg) => socket_probe::serve(cfg),
        #[cfg(feature = "lmdb")]
        Command::LmdbImport { fixture, dir } => lmdb_baseline::import(&fixture, &dir),
        #[cfg(feature = "lmdb")]
        Command::LmdbServe {
            dir,
            clients,
            extra_clocks,
        } => lmdb_baseline::serve(&dir, clients, extra_clocks),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_command_groups_and_admission_flags() {
        use clap::CommandFactory;
        Cli::command().debug_assert();
        let parse = |opts: &str| {
            Cli::try_parse_from(
                ["test", "serve", "fixture"]
                    .into_iter()
                    .chain(opts.split_whitespace()),
            )
        };
        assert!(parse("").is_ok());
        assert!(parse("--server-batch full --server-batch-size 16 --batch-audit").is_ok());
        assert!(
            parse("--clock retire --target-us 44 --predict-budget --idle-reset-us 100000").is_ok()
        );
        assert!(parse("--target-us 700 --initial-limit 8 --max-outstanding 64 --control-trace --clock sampled").is_ok());
        for invalid in [
            "--target-us 0",
            "--preset retire --clock precise",
            "--preset retire --linked",
            "--preset retire --transfer splice",
            "--clock retire --target-us 44 --idle-reset-us 50",
            "--clock retire --target-us 44 --predict-budget --idle-reset-us 0",
            "--clock retire --target-us 44 --sample-audit --residence-audit",
            "--control-us 500",
            "--initial-limit 4",
            "--control-trace",
            "--target-us 500 --control-us 0",
            "--server-batch unknown",
            "--server-batch-size 0",
            "--server-batch-size 17",
        ] {
            assert!(parse(invalid).is_err());
        }
    }
}
