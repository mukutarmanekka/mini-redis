use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use mini_redis::server::{self, SharedStore};
use mini_redis::storage::Store;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{RwLock, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;

async fn start_server() -> (SocketAddr, JoinHandle<io::Result<()>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let store: SharedStore = Arc::new(RwLock::new(Store::new()));
    let task = tokio::spawn(server::run(listener, store));
    (address, task)
}

async fn start_server_with_shutdown()
-> (SocketAddr, oneshot::Sender<()>, JoinHandle<io::Result<()>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let store: SharedStore = Arc::new(RwLock::new(Store::new()));
    let (shutdown_sender, shutdown_receiver) = oneshot::channel();
    let task = tokio::spawn(server::run_with_shutdown(listener, store, async move {
        let _ = shutdown_receiver.await;
    }));
    (address, shutdown_sender, task)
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

#[tokio::test]
async fn graceful_shutdown_closes_idle_clients_and_stops_accepting_connections() {
    let (address, shutdown_sender, server_task) = start_server_with_shutdown().await;
    let mut first_client = BufReader::new(TcpStream::connect(address).await.unwrap());
    let mut second_client = BufReader::new(TcpStream::connect(address).await.unwrap());

    assert_eq!(send_command(&mut first_client, "PING").await, "PONG");
    assert_eq!(send_command(&mut second_client, "PING").await, "PONG");

    shutdown_sender.send(()).unwrap();

    let mut first_response = String::new();
    let first_read = timeout(
        Duration::from_secs(1),
        first_client.read_line(&mut first_response),
    )
    .await
    .expect("first client should be closed promptly")
    .unwrap();
    assert_eq!(first_read, 0);

    let mut second_response = String::new();
    let second_read = timeout(
        Duration::from_secs(1),
        second_client.read_line(&mut second_response),
    )
    .await
    .expect("second client should be closed promptly")
    .unwrap();
    assert_eq!(second_read, 0);

    timeout(Duration::from_secs(1), server_task)
        .await
        .expect("server should finish draining its connection tasks")
        .unwrap()
        .unwrap();

    assert!(TcpStream::connect(address).await.is_err());
}

#[tokio::test]
async fn supports_expire_and_ttl_commands() {
    let (address, server_task) = start_server().await;
    let mut client = BufReader::new(TcpStream::connect(address).await.unwrap());

    assert_eq!(send_command(&mut client, "SET session active").await, "OK");
    assert_eq!(send_command(&mut client, "TTL session").await, "-1");
    assert_eq!(send_command(&mut client, "EXPIRE session 5").await, "1");
    let remaining = send_command(&mut client, "TTL session").await;
    assert!((0..=5).contains(&remaining.parse::<i64>().unwrap()));
    assert_eq!(send_command(&mut client, "EXPIRE missing 5").await, "0");
    assert_eq!(
        send_command(&mut client, "EXPIRE session -1").await,
        "ERR EXPIRE seconds must be a non-negative integer"
    );
    assert_eq!(
        send_command(&mut client, "TTL session extra").await,
        "ERR TTL accepts exactly one key"
    );

    server_task.abort();
}

#[tokio::test]
async fn expired_keys_are_missing_to_all_commands() {
    let (address, server_task) = start_server().await;
    let mut client = BufReader::new(TcpStream::connect(address).await.unwrap());

    assert_eq!(
        send_command(&mut client, "SET short-lived value").await,
        "OK"
    );
    assert_eq!(send_command(&mut client, "EXPIRE short-lived 1").await, "1");
    tokio::time::sleep(Duration::from_millis(1_100)).await;

    assert_eq!(send_command(&mut client, "GET short-lived").await, "(nil)");
    assert_eq!(send_command(&mut client, "EXISTS short-lived").await, "0");
    assert_eq!(send_command(&mut client, "TTL short-lived").await, "-2");
    assert_eq!(send_command(&mut client, "DEL short-lived").await, "0");

    server_task.abort();
}

#[tokio::test]
async fn zero_second_expiration_removes_key_on_next_access() {
    let (address, server_task) = start_server().await;
    let mut client = BufReader::new(TcpStream::connect(address).await.unwrap());

    assert_eq!(send_command(&mut client, "SET instant value").await, "OK");
    assert_eq!(send_command(&mut client, "EXPIRE instant 0").await, "1");
    assert_eq!(send_command(&mut client, "GET instant").await, "(nil)");
    assert_eq!(send_command(&mut client, "TTL instant").await, "-2");

    server_task.abort();
}
