# Mini Redis text protocol

Mini Redis uses a deliberately small, newline-delimited text protocol. Each request is one UTF-8 line and each response is one UTF-8 line. Clients may send multiple commands over the same TCP connection.

This is a learning protocol, not the Redis Serialization Protocol (RESP), and it is not compatible with standard Redis clients.

## Commands

| Request | Response | Meaning |
| --- | --- | --- |
| `PING` | `PONG` | Health check. |
| `SET key value` | `OK` | Insert or replace a value. Setting a key again clears its previous expiry. |
| `GET key` | The stored value, or `(nil)` | Retrieve a value. |
| `DEL key` | `1` or `0` | Remove a key; `1` means it existed. |
| `EXISTS key` | `1` or `0` | Check key presence. |
| `EXPIRE key seconds` | `1` or `0` | Assign a non-negative, whole-second TTL. Returns `0` if the key does not exist. |
| `TTL key` | Seconds, `-1`, or `-2` | Return whole seconds remaining; `-1` means the key has no expiry; `-2` means it is missing or expired. |

Commands are case-insensitive. Keys are single whitespace-delimited tokens. Values may contain spaces but cannot contain a newline because a newline terminates a request. Empty values are not currently supported. Each request is limited to 65,536 bytes, including its line ending. Oversized lines are discarded through the next newline and receive an `ERR` response; the client connection remains usable. Non-UTF-8 request lines also receive an `ERR` response.

## Expiration behavior

Expiration uses a monotonic clock, so wall-clock adjustments do not extend or shorten a key's lifetime. Expired keys are treated as missing when accessed. The server also runs a periodic cleanup pass every second so expired keys that are never accessed can be reclaimed.

`SET` replaces the entire entry and clears any previous TTL. `EXPIRE key 0` expires a live key immediately. Negative or non-integer TTL values are rejected. Durations that cannot be represented by the platform monotonic clock are also rejected.

## Errors

Invalid requests receive an `ERR` response, for example:

```text
GET
ERR GET requires a key
```

Malformed commands do not close the connection; the server continues reading subsequent lines.

## Example session

```text
> PING
PONG
> SET session active
OK
> TTL session
-1
> EXPIRE session 30
1
> TTL session
29
> GET session
active
```

## Framing

- Requests are UTF-8 text terminated by LF (`\n`); CRLF is also accepted.
- Responses are UTF-8 text terminated by LF (`\n`).
- One command is processed at a time per connection, in the order received.
- Multiple clients are served concurrently and share the same in-memory store.
- Data is volatile and is lost when the server process stops.

## Server shutdown

Press Ctrl+C in the server terminal to request graceful shutdown. The listener stops accepting new connections, active handlers are notified to close, and the server waits for their tasks to finish. A command already being processed is allowed to write its response before the connection closes; idle client connections are closed promptly.
