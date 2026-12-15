# Mini Redis text protocol

Mini Redis currently uses a deliberately small, newline-delimited text protocol. Each request is one UTF-8 line and each response is one UTF-8 line. Clients may send multiple commands over the same TCP connection.

This is a learning protocol, not the Redis Serialization Protocol (RESP), and it is not compatible with standard Redis clients.

## Commands

| Request | Response | Meaning |
| --- | --- | --- |
| `PING` | `PONG` | Health check. |
| `SET key value` | `OK` | Insert or replace a value. The value includes all text after the key separator, including internal spaces. |
| `GET key` | The stored value, or `(nil)` | Retrieve a value. |
| `DEL key` | `1` or `0` | Remove a key; `1` means it existed. |
| `EXISTS key` | `1` or `0` | Check key presence. |

Commands are case-insensitive. Keys are single whitespace-delimited tokens. Values may contain spaces but cannot contain a newline because a newline terminates a request. Empty values are not currently supported.

## Errors

Invalid requests receive an `ERR` response, for example:

```text
GET
ERR GET requires a key
```

A malformed command does not close the connection; the server continues reading subsequent lines.

## Example session

```text
> PING
PONG
> SET greeting hello from Rust
OK
> GET greeting
hello from Rust
> EXISTS greeting
1
> DEL greeting
1
> GET greeting
(nil)
```

## Framing

- Requests are UTF-8 text terminated by LF (`\n`); CRLF is also accepted.
- Responses are UTF-8 text terminated by LF (`\n`).
- One command is processed at a time per connection, in the order received.
- Multiple clients are served concurrently and share the same in-memory store.
- Data is volatile and is lost when the server process stops.

## Server shutdown

Press Ctrl+C in the server terminal to request graceful shutdown. The listener stops accepting new connections, active handlers are notified to close, and the server waits for their tasks to finish. A command already being processed is allowed to write its response before the connection closes; idle client connections are closed promptly.
