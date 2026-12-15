use std::io;
use std::net::SocketAddr;
use std::sync::Arc;

use mini_redis::server::{self, SharedStore};
use mini_redis::storage::Store;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::RwLock;
use tokio::task::JoinHandle;

async fn start_server() -> (SocketAddr, JoinHandle<io::Result<()>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let store: SharedStore = Arc::new(RwLock::new(Store::new()));
    let task = tokio::spawn(server::run(listener, store));
    (address, task)
}

async fn send_command(client: &mut BufReader<TcpStream>, command: &str) -> String {
    client
        .get_mut()
        .write_all(format!("{command}\n").as_bytes())
        .await
        .unwrap();
    client.get_mut().flush().await.unwrap();

    let mut response = String::new();
    client.read_line(&mut response).await.unwrap();
    response.trim_end().to_owned()
}

#[tokio::test]
async fn responds_to_ping() {
    let (address, server_task) = start_server().await;
    let mut client = BufReader::new(TcpStream::connect(address).await.unwrap());

    assert_eq!(send_command(&mut client, "PING").await, "PONG");

    server_task.abort();
}

#[tokio::test]
async fn supports_set_get_exists_and_delete_over_tcp() {
    let (address, server_task) = start_server().await;
    let mut client = BufReader::new(TcpStream::connect(address).await.unwrap());

    assert_eq!(send_command(&mut client, "SET language Rust").await, "OK");
    assert_eq!(send_command(&mut client, "GET language").await, "Rust");
    assert_eq!(send_command(&mut client, "EXISTS language").await, "1");
    assert_eq!(send_command(&mut client, "DEL language").await, "1");
    assert_eq!(send_command(&mut client, "GET language").await, "(nil)");
    assert_eq!(send_command(&mut client, "DEL language").await, "0");

    server_task.abort();
}

#[tokio::test]
async fn stores_values_with_spaces_and_keeps_connection_open_after_errors() {
    let (address, server_task) = start_server().await;
    let mut client = BufReader::new(TcpStream::connect(address).await.unwrap());

    assert_eq!(
        send_command(&mut client, "SET greeting hello from Rust").await,
        "OK"
    );
    assert_eq!(
        send_command(&mut client, "GET greeting").await,
        "hello from Rust"
    );
    assert_eq!(
        send_command(&mut client, "GET").await,
        "ERR GET requires a key"
    );
    assert_eq!(send_command(&mut client, "PING").await, "PONG");

    server_task.abort();
}

#[tokio::test]
async fn clients_share_the_same_store() {
    let (address, server_task) = start_server().await;
    let mut first_client = BufReader::new(TcpStream::connect(address).await.unwrap());
    let mut second_client = BufReader::new(TcpStream::connect(address).await.unwrap());

    assert_eq!(
        send_command(&mut first_client, "SET shared value").await,
        "OK"
    );
    assert_eq!(
        send_command(&mut second_client, "GET shared").await,
        "value"
    );

    server_task.abort();
}
