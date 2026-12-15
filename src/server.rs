//! A small line-oriented TCP server for the Mini Redis command set.

use std::future::Future;
use std::io;
use std::sync::Arc;

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{RwLock, watch};
use tokio::task::JoinSet;

use crate::storage::Store;

/// Store state shared by all connected clients.
pub type SharedStore = Arc<RwLock<Store>>;

/// Accepts clients continuously without a shutdown condition.
///
/// Applications should generally use [`run_with_shutdown`] so that active
/// connections can be stopped cleanly when the process receives a signal.
pub async fn run(listener: TcpListener, store: SharedStore) -> io::Result<()> {
    run_with_shutdown(listener, store, std::future::pending()).await
}

/// Accepts TCP clients until `shutdown` completes, then closes active clients
/// and waits for their connection tasks to finish.
///
/// A command already being processed is allowed to finish its response. The
/// server then closes that connection instead of waiting indefinitely for the
/// next command from an idle client.
pub async fn run_with_shutdown<F>(
    listener: TcpListener,
    store: SharedStore,
    shutdown: F,
) -> io::Result<()>
where
    F: Future<Output = ()> + Send,
{
    let (shutdown_sender, shutdown_receiver) = watch::channel(false);
    let mut connection_tasks = JoinSet::new();
    tokio::pin!(shutdown);

    loop {
        tokio::select! {
            _ = &mut shutdown => {
                break;
            }
            accepted = listener.accept() => {
                let (stream, peer_address) = accepted?;
                let store = Arc::clone(&store);
                let shutdown_receiver = shutdown_receiver.clone();

                connection_tasks.spawn(async move {
                    if let Err(error) = handle_connection(stream, store, shutdown_receiver).await {
                        eprintln!("client {peer_address} disconnected with error: {error}");
                    }
                });
            }
            Some(result) = connection_tasks.join_next(), if !connection_tasks.is_empty() => {
                log_task_result(result);
            }
        }
    }

    // Notify all active handlers. They finish any in-flight command, observe
    // the signal before reading another request, and close their sockets.
    let _ = shutdown_sender.send(true);

    while let Some(result) = connection_tasks.join_next().await {
        log_task_result(result);
    }

    Ok(())
}

fn log_task_result(result: Result<(), tokio::task::JoinError>) {
    if let Err(error) = result {
        if !error.is_cancelled() {
            eprintln!("client task failed: {error}");
        }
    }
}

async fn handle_connection(
    stream: TcpStream,
    store: SharedStore,
    mut shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let mut line = String::new();

    loop {
        line.clear();
        let bytes_read = tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(());
                }
                continue;
            }
            result = reader.read_line(&mut line) => result?,
        };

        if bytes_read == 0 {
            return Ok(());
        }

        let response = match parse_command(&line) {
            Ok(command) => execute_command(command, &store).await,
            Err(message) => format!("ERR {message}\n"),
        };

        write_half.write_all(response.as_bytes()).await?;
        write_half.flush().await?;
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Command {
    Ping,
    Set { key: String, value: String },
    Get { key: String },
    Del { key: String },
    Exists { key: String },
}

fn parse_command(line: &str) -> Result<Command, &'static str> {
    let line = line.trim_end_matches(['\r', '\n']).trim_start();
    if line.is_empty() {
        return Err("empty command");
    }

    let (verb, arguments) = match line.split_once(char::is_whitespace) {
        Some((verb, arguments)) => (verb, arguments.trim_start()),
        None => (line, ""),
    };

    match verb.to_ascii_uppercase().as_str() {
        "PING" if arguments.is_empty() => Ok(Command::Ping),
        "PING" => Err("PING does not accept arguments"),
        "SET" => {
            let (key, value) = arguments
                .split_once(char::is_whitespace)
                .ok_or("SET requires a key and a value")?;
            let value = value.trim_start();
            if key.is_empty() || value.is_empty() {
                return Err("SET requires a key and a value");
            }
            Ok(Command::Set {
                key: key.to_owned(),
                value: value.to_owned(),
            })
        }
        "GET" => {
            let mut parts = arguments.split_whitespace();
            let key = parts.next().ok_or("GET requires a key")?;
            if parts.next().is_some() {
                return Err("GET accepts exactly one key");
            }
            Ok(Command::Get {
                key: key.to_owned(),
            })
        }
        "DEL" => {
            let mut parts = arguments.split_whitespace();
            let key = parts.next().ok_or("DEL requires a key")?;
            if parts.next().is_some() {
                return Err("DEL accepts exactly one key");
            }
            Ok(Command::Del {
                key: key.to_owned(),
            })
        }
        "EXISTS" => {
            let mut parts = arguments.split_whitespace();
            let key = parts.next().ok_or("EXISTS requires a key")?;
            if parts.next().is_some() {
                return Err("EXISTS accepts exactly one key");
            }
            Ok(Command::Exists {
                key: key.to_owned(),
            })
        }
        _ => Err("unknown command"),
    }
}

async fn execute_command(command: Command, store: &SharedStore) -> String {
    match command {
        Command::Ping => "PONG\n".to_owned(),
        Command::Set { key, value } => {
            store.write().await.set(key, value);
            "OK\n".to_owned()
        }
        Command::Get { key } => store
            .read()
            .await
            .get(&key)
            .map_or_else(|| "(nil)\n".to_owned(), |value| format!("{value}\n")),
        Command::Del { key } => {
            let removed = store.write().await.delete(&key);
            format!("{}\n", u8::from(removed))
        }
        Command::Exists { key } => {
            let exists = store.read().await.exists(&key);
            format!("{}\n", u8::from(exists))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Command, parse_command};

    #[test]
    fn parses_set_values_containing_spaces() {
        assert_eq!(
            parse_command("SET greeting hello from Rust\r\n"),
            Ok(Command::Set {
                key: "greeting".to_owned(),
                value: "hello from Rust".to_owned(),
            })
        );
    }

    #[test]
    fn parses_commands_case_insensitively() {
        assert_eq!(parse_command("ping\n"), Ok(Command::Ping));
    }

    #[test]
    fn rejects_commands_with_invalid_arguments() {
        assert_eq!(
            parse_command("GET key extra"),
            Err("GET accepts exactly one key")
        );
        assert_eq!(
            parse_command("SET key"),
            Err("SET requires a key and a value")
        );
        assert_eq!(parse_command("NOPE\n"), Err("unknown command"));
    }
}
