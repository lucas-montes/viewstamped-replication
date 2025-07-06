use std::net::SocketAddr;

use clap::Parser;


mod node;
mod server;

#[derive(Debug, Parser)]
pub struct Cli {
    /// Address to bind the server to
    #[arg(short, long)]
    addr: SocketAddr,
    /// Addresses of other nodes in the cluster
    #[arg(short, long, num_args = 0..)]
    nodes: Vec<SocketAddr>,
    /// Size of the channels used for communication between the server and the state
    #[arg(long, default_value_t = 100)]
    node_channel_size: usize,
    #[arg(long, default_value_t = 62984295692)]
    seed: u64,
}

fn main() {
    let cli = Cli::parse();
    let span = tracing::span!(tracing::Level::INFO, "vsr", addr = %cli.addr);
    let _enter = span.enter();

    println!("Hello, world!");
}
