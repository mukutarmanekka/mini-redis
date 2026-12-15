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
    server::run(listener, store).await
}
