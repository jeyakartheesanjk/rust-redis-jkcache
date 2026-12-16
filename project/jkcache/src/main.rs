use std::collections::HashMap;
use std::io;
use std::sync::Arc;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::RwLock;

type Store = Arc<RwLock<HashMap<String, Vec<u8>>>>;

const MAX_ARRAY_ITEMS: usize = 128;
const MAX_BULK_BYTES: usize = 1024 * 1024;
const MAX_LINE_BYTES: usize = 64;

async fn read_resp_command(
    reader: &mut BufReader<OwnedReadHalf>,
) -> io::Result<Option<Vec<Vec<u8>>>> {
    let mut line = String::new();
    let bytes_read = reader.read_line(&mut line).await?;

    if bytes_read == 0 {
        return Ok(None);
    }

    if bytes_read > MAX_LINE_BYTES || !line.ends_with("\r\n") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid or oversized RESP array header",
        ));
    }

    let count_text = line
        .strip_prefix('*')
        .and_then(|value| value.strip_suffix("\r\n"))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "expected RESP array"))?;

    let count: usize = count_text
        .parse()
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid array length"))?;

    if count == 0 || count > MAX_ARRAY_ITEMS {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "array length outside allowed range",
        ));
    }

    let mut args = Vec::with_capacity(count);

    for _ in 0..count {
        line.clear();
        let header_size = reader.read_line(&mut line).await?;

        if header_size == 0 || header_size > MAX_LINE_BYTES || !line.ends_with("\r\n") {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid bulk string header",
            ));
        }

        let length_text = line
            .strip_prefix('$')
            .and_then(|value| value.strip_suffix("\r\n"))
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "expected bulk string"))?;

        let length: usize = length_text.parse().map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "invalid bulk string length")
        })?;

        if length > MAX_BULK_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "bulk string too large",
            ));
        }

        let mut data = vec![0_u8; length];
        reader.read_exact(&mut data).await?;

        let mut terminator = [0_u8; 2];
        reader.read_exact(&mut terminator).await?;

        if terminator != *b"\r\n" {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "missing bulk string terminator",
            ));
        }

        args.push(data);
    }

    Ok(Some(args))
}

fn simple_string(value: &str) -> Vec<u8> {
    format!("+{}\r\n", value).into_bytes()
}

fn error_reply(value: &str) -> Vec<u8> {
    format!("-ERR {}\r\n", value).into_bytes()
}

fn integer_reply(value: i64) -> Vec<u8> {
    format!(":{}\r\n", value).into_bytes()
}

fn bulk_reply(value: &[u8]) -> Vec<u8> {
    let mut response = format!("${}\r\n", value.len()).into_bytes();
    response.extend_from_slice(value);
    response.extend_from_slice(b"\r\n");
    response
}

fn null_bulk_reply() -> Vec<u8> {
    b"$-1\r\n".to_vec()
}

async fn execute_command(args: Vec<Vec<u8>>, store: &Store) -> Vec<u8> {
    if args.is_empty() {
        return error_reply("empty command");
    }

    let command = match std::str::from_utf8(&args[0]) {
        Ok(value) => value.to_ascii_uppercase(),
        Err(_) => return error_reply("command must be valid UTF-8"),
    };

    match command.as_str() {
        "PING" => {
            if args.len() == 1 {
                simple_string("PONG")
            } else if args.len() == 2 {
                bulk_reply(&args[1])
            } else {
                error_reply("wrong number of arguments for PING")
            }
        }

        "ECHO" => {
            if args.len() != 2 {
                return error_reply("wrong number of arguments for ECHO");
            }
            bulk_reply(&args[1])
        }

        "SET" => {
            if args.len() != 3 {
                return error_reply("usage: SET key value");
            }

            let key = match std::str::from_utf8(&args[1]) {
                Ok(value) => value.to_string(),
                Err(_) => return error_reply("key must be valid UTF-8"),
            };

            let mut db = store.write().await;
            db.insert(key, args[2].clone());
            simple_string("OK")
        }

        "GET" => {
            if args.len() != 2 {
                return error_reply("usage: GET key");
            }

            let key = match std::str::from_utf8(&args[1]) {
                Ok(value) => value,
                Err(_) => return error_reply("key must be valid UTF-8"),
            };

            let db = store.read().await;
            match db.get(key) {
                Some(value) => bulk_reply(value),
                None => null_bulk_reply(),
            }
        }

        "DEL" => {
            if args.len() < 2 {
                return error_reply("usage: DEL key [key ...]");
            }

            let mut db = store.write().await;
            let mut deleted = 0_i64;

            for raw_key in &args[1..] {
                if let Ok(key) = std::str::from_utf8(raw_key) {
                    if db.remove(key).is_some() {
                        deleted += 1;
                    }
                }
            }

            integer_reply(deleted)
        }

        "EXISTS" => {
            if args.len() < 2 {
                return error_reply("usage: EXISTS key [key ...]");
            }

            let db = store.read().await;
            let mut found = 0_i64;

            for raw_key in &args[1..] {
                if let Ok(key) = std::str::from_utf8(raw_key) {
                    if db.contains_key(key) {
                        found += 1;
                    }
                }
            }

            integer_reply(found)
        }

        "INCR" => {
            if args.len() != 2 {
                return error_reply("usage: INCR key");
            }

            let key = match std::str::from_utf8(&args[1]) {
                Ok(value) => value.to_string(),
                Err(_) => return error_reply("key must be valid UTF-8"),
            };

            let mut db = store.write().await;

            let current = match db.get(&key) {
                Some(bytes) => match std::str::from_utf8(bytes)
                    .ok()
                    .and_then(|value| value.parse::<i64>().ok())
                {
                    Some(number) => number,
                    None => return error_reply("value is not an integer"),
                },
                None => 0,
            };

            let next = match current.checked_add(1) {
                Some(value) => value,
                None => return error_reply("integer overflow"),
            };

            db.insert(key, next.to_string().into_bytes());
            integer_reply(next)
        }

        "DBSIZE" => {
            if args.len() != 1 {
                return error_reply("wrong number of arguments for DBSIZE");
            }

            let db = store.read().await;
            integer_reply(db.len() as i64)
        }

        "FLUSHDB" => {
            if args.len() != 1 {
                return error_reply("wrong number of arguments for FLUSHDB");
            }

            let mut db = store.write().await;
            db.clear();
            simple_string("OK")
        }

        _ => error_reply("unknown command"),
    }
}

async fn handle_connection(stream: TcpStream, store: Store) -> io::Result<()> {
    let (read_half, mut write_half): (OwnedReadHalf, OwnedWriteHalf) = stream.into_split();

    let mut reader = BufReader::new(read_half);

    loop {
        let args = match read_resp_command(&mut reader).await {
            Ok(Some(args)) => args,
            Ok(None) => break,
            Err(error) => {
                let reply = error_reply("invalid request");
                let _ = write_half.write_all(&reply).await;
                eprintln!("Protocol error: {error}");
                break;
            }
        };

        let response = execute_command(args, &store).await;
        write_half.write_all(&response).await?;
    }

    Ok(())
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let address = "127.0.0.1:6380";
    let listener = TcpListener::bind(address).await?;

    let store: Store = Arc::new(RwLock::new(HashMap::new()));

    println!("JKCache listening on {address}");

    loop {
        let (stream, peer) = listener.accept().await?;
        let store = Arc::clone(&store);

        eprintln!("Client connected: {peer}");

        tokio::spawn(async move {
            if let Err(error) = handle_connection(stream, store).await {
                eprintln!("Client error: {error}");
            }
        });
    }
}
