//! A small line-oriented TCP server for the Mini Redis command set.

use std::future::Future;
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{RwLock, watch};
use tokio::task::JoinSet;
use tokio::time::{self, MissedTickBehavior};

use crate::storage::Store;

/// Store state shared by all connected clients.
pub type SharedStore = Arc<RwLock<Store>>;

/// Maximum size of one newline-delimited request, including its line ending.
pub const MAX_COMMAND_BYTES: usize = 64 * 1024;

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
    let mut expiration_tick = time::interval(Duration::from_secs(1));
    expiration_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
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
            _ = expiration_tick.tick() => {
                store.write().await.purge_expired();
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
    let mut line = Vec::new();

    loop {
        let request = tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(());
                }
                continue;
            }
            result = read_request_line(&mut reader, &mut line) => result?,
        };

        let response = match request {
            RequestLine::Eof => return Ok(()),
            RequestLine::TooLong => {
                format!("ERR command exceeds maximum length of {MAX_COMMAND_BYTES} bytes\n")
            }
            RequestLine::Line(bytes) => match String::from_utf8(bytes) {
                Ok(line) => match parse_command(&line) {
                    Ok(command) => execute_command(command, &store).await,
                    Err(message) => format!("ERR {message}\n"),
                },
                Err(_) => "ERR command must be valid UTF-8\n".to_owned(),
            },
        };

        write_half.write_all(response.as_bytes()).await?;
        write_half.flush().await?;
    }
}

enum RequestLine {
    Line(Vec<u8>),
    TooLong,
    Eof,
}

async fn read_request_line<R>(reader: &mut R, line: &mut Vec<u8>) -> io::Result<RequestLine>
where
    R: AsyncBufRead + Unpin,
{
    line.clear();
    let mut received_bytes = false;
    let mut too_long = false;

    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return Ok(if !received_bytes {
                RequestLine::Eof
            } else if too_long {
                RequestLine::TooLong
            } else {
                RequestLine::Line(std::mem::take(line))
            });
        }

        let newline_position = available.iter().position(|byte| *byte == b'\n');
        let consumed = newline_position.map_or(available.len(), |position| position + 1);
        received_bytes = true;

        if !too_long && line.len().saturating_add(consumed) <= MAX_COMMAND_BYTES {
            line.extend_from_slice(&available[..consumed]);
        } else {
            too_long = true;
            line.clear();
        }

        reader.consume(consumed);

        if newline_position.is_some() {
            return Ok(if too_long {
                RequestLine::TooLong
            } else {
                RequestLine::Line(std::mem::take(line))
            });
        }
    }
}
#[derive(Debug, PartialEq, Eq)]
enum Command {
    Ping,
    Set { key: String, value: String },
    Get { key: String },
    Del { key: String },
    Exists { key: String },
    Expire { key: String, seconds: u64 },
    Ttl { key: String },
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
        "EXPIRE" => {
            let mut parts = arguments.split_whitespace();
            let key = parts.next().ok_or("EXPIRE requires a key and seconds")?;
            let seconds = parts.next().ok_or("EXPIRE requires a key and seconds")?;
            if parts.next().is_some() {
                return Err("EXPIRE accepts exactly a key and seconds");
            }
            let seconds = seconds
                .parse::<u64>()
                .map_err(|_| "EXPIRE seconds must be a non-negative integer")?;
            if Instant::now()
                .checked_add(Duration::from_secs(seconds))
                .is_none()
            {
                return Err("EXPIRE seconds exceed the supported clock range");
            }
            Ok(Command::Expire {
                key: key.to_owned(),
                seconds,
            })
        }
        "TTL" => {
            let mut parts = arguments.split_whitespace();
            let key = parts.next().ok_or("TTL requires a key")?;
            if parts.next().is_some() {
                return Err("TTL accepts exactly one key");
            }
            Ok(Command::Ttl {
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
            .write()
            .await
            .get(&key)
            .map_or_else(|| "(nil)\n".to_owned(), |value| format!("{value}\n")),
        Command::Del { key } => {
            let removed = store.write().await.delete(&key);
            format!("{}\n", u8::from(removed))
        }
        Command::Exists { key } => {
            let exists = store.write().await.exists(&key);
            format!("{}\n", u8::from(exists))
        }
        Command::Expire { key, seconds } => {
            let updated = store
                .write()
                .await
                .expire(&key, Duration::from_secs(seconds));
            format!("{}\n", u8::from(updated))
        }
        Command::Ttl { key } => {
            let ttl = store.write().await.ttl(&key);
            format!("{ttl}\n")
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
    fn parses_expire_and_ttl_commands() {
        assert_eq!(
            parse_command("EXPIRE session 30"),
            Ok(Command::Expire {
                key: "session".to_owned(),
                seconds: 30,
            })
        );
        assert_eq!(
            parse_command("TTL session"),
            Ok(Command::Ttl {
                key: "session".to_owned(),
            })
        );
    }

    #[test]
    fn rejects_invalid_expire_and_ttl_arguments() {
        assert_eq!(
            parse_command("EXPIRE key -1"),
            Err("EXPIRE seconds must be a non-negative integer")
        );
        assert_eq!(
            parse_command("EXPIRE key 1 extra"),
            Err("EXPIRE accepts exactly a key and seconds")
        );
        assert_eq!(parse_command("TTL"), Err("TTL requires a key"));
        assert_eq!(
            parse_command("EXPIRE key 18446744073709551615"),
            Err("EXPIRE seconds exceed the supported clock range")
        );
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
