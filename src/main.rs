mod cli;
mod config;
mod daemon;
mod logging;
mod paths;
mod proxy;
mod state;
mod tunnel;

use clap::Parser;

#[tokio::main]
async fn main() {
    let cli = cli::Cli::parse();
    if let Err(err) = cli::dispatch(cli).await {
        eprintln!("ds-tunnel: error: {err:#}");
        std::process::exit(1);
    }
}
