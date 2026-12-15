use std::io;
use std::sync::Arc;

use mini_redis::DEFAULT_BIND_ADDRESS;
use mini_redis::server::{self, SharedStore};
use mini_redis::storage::Store;
use tokio::net::TcpListener;
use tokio::sync::RwLock;

#[tokio::main]
async fn main() -> io::Result<()> {
    let listener = TcpListener::bind(DEFAULT_BIND_ADDRESS).await?;
    let address = listener.local_addr()?;
    let store: SharedStore = Arc::new(RwLock::new(Store::new()));

    println!("Mini Redis listening on {address}");
    server::run_with_shutdown(listener, store, async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            eprintln!("failed to listen for shutdown signal: {error}");
        }
        println!("Shutdown signal received; closing active clients...");
    })
    .await?;

    println!("Mini Redis shut down gracefully");
    Ok(())
}
