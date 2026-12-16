//! JKCache V2: MINE, not from the script. The script's server (../jkcache) is unchanged.
//!
//! Changes, each tied to a test result or to the script's own roadmap (Appendix E):
//! 1. FIX: header lines are read with a hard 64-byte cap. V1 buffered a 1 GiB header before checking its length.
//! 2. FIX: an accept() error never stops the server, and a client limit (like Redis's maxclients) is derived from
//!    the open-file limit. V1 exited with "Too many open files" at client 247 and lost every key.
//! 3. Roadmap: replies are batched and flushed only when no more input is buffered (pipelining), TCP_NODELAY.
//! 4. Roadmap: sharded store (std RwLock per shard, never held across .await); --shards 1 gives one global lock.
//! 5. Roadmap: binary-safe keys, strict INCR parsing (rejects "+5" and "007" like Redis), graceful Ctrl-C, unit tests.
use std::collections::hash_map::RandomState;
use std::collections::HashMap;
use std::hash::BuildHasher;
use std::io;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader, BufWriter};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

const MAX_ARRAY_ITEMS: usize = 128;
const MAX_BULK_BYTES: usize = 1024 * 1024;
const MAX_LINE_BYTES: usize = 64;

type Map = HashMap<Vec<u8>, Vec<u8>>;

struct Store {
    shards: Vec<RwLock<Map>>,
    hasher: RandomState,
}

impl Store {
    fn new(shards: usize) -> Self {
        Store {
            shards: (0..shards.max(1))
                .map(|_| RwLock::new(Map::new()))
                .collect(),
            hasher: RandomState::new(),
        }
    }

    fn shard(&self, key: &[u8]) -> &RwLock<Map> {
        let h = self.hasher.hash_one(key) as usize;
        &self.shards[h % self.shards.len()]
    }
}

fn invalid(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

/// One client connection: buffered input and buffered output.
struct Conn<R, W> {
    r: BufReader<R>,
    w: BufWriter<W>,
}

impl<R: AsyncRead + Unpin, W: AsyncWrite + Unpin> Conn<R, W> {
    fn new(r: R, w: W) -> Self {
        Conn {
            r: BufReader::new(r),
            w: BufWriter::new(w),
        }
    }

    /// Buffered input. Pending replies are flushed before we wait for more bytes, so a pipelining client is
    /// never left waiting for replies we are holding back.
    async fn fill(&mut self) -> io::Result<&[u8]> {
        if self.r.buffer().is_empty() {
            self.w.flush().await?;
        }
        self.r.fill_buf().await
    }

    /// Reads one header line ("*3\r\n", "$5\r\n"), never buffering more than MAX_LINE_BYTES. Returns 0 at EOF.
    async fn read_header(&mut self, line: &mut Vec<u8>) -> io::Result<usize> {
        line.clear();
        loop {
            let buf = self.fill().await?;
            if buf.is_empty() {
                return Ok(line.len());
            }
            let (take, done) = match buf.iter().position(|&b| b == b'\n') {
                Some(i) => (i + 1, true),
                None => (buf.len(), false),
            };
            if line.len() + take > MAX_LINE_BYTES {
                return Err(invalid("header line too long"));
            }
            line.extend_from_slice(&buf[..take]);
            self.r.consume(take);
            if done {
                return Ok(line.len());
            }
        }
    }

    /// Reads exactly `len` bytes plus CRLF.
    async fn read_bulk(&mut self, len: usize) -> io::Result<Vec<u8>> {
        let mut data = Vec::with_capacity(len + 2);
        while data.len() < len + 2 {
            let buf = self.fill().await?;
            if buf.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "connection closed mid-value",
                ));
            }
            let n = buf.len().min(len + 2 - data.len());
            data.extend_from_slice(&buf[..n]);
            self.r.consume(n);
        }
        if &data[len..] != b"\r\n" {
            return Err(invalid("missing bulk string terminator"));
        }
        data.truncate(len);
        Ok(data)
    }

    async fn read_command(&mut self) -> io::Result<Option<Vec<Vec<u8>>>> {
        let mut line = Vec::with_capacity(MAX_LINE_BYTES);
        if self.read_header(&mut line).await? == 0 {
            return Ok(None);
        }
        let count = parse_len(&line, b'*').ok_or_else(|| invalid("expected RESP array"))?;
        if count == 0 || count > MAX_ARRAY_ITEMS {
            return Err(invalid("array length outside allowed range"));
        }
        let mut args = Vec::with_capacity(count);
        for _ in 0..count {
            if self.read_header(&mut line).await? == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "connection closed mid-command",
                ));
            }
            let len = parse_len(&line, b'$').ok_or_else(|| invalid("expected bulk string"))?;
            if len > MAX_BULK_BYTES {
                return Err(invalid("bulk string too large"));
            }
            args.push(self.read_bulk(len).await?);
        }
        Ok(Some(args))
    }
}

/// "*3\r\n" -> 3. Digits only: no sign, no spaces.
fn parse_len(line: &[u8], prefix: u8) -> Option<usize> {
    let body = line.strip_prefix(&[prefix])?.strip_suffix(b"\r\n")?;
    if body.is_empty() || !body.iter().all(u8::is_ascii_digit) {
        return None;
    }
    std::str::from_utf8(body).ok()?.parse().ok()
}

/// Redis-style integer: optional '-', digits, no leading zeros, no '+', no spaces.
fn parse_i64_strict(b: &[u8]) -> Option<i64> {
    let digits = b.strip_prefix(b"-").unwrap_or(b);
    if digits.is_empty()
        || !digits.iter().all(u8::is_ascii_digit)
        || (digits.len() > 1 && digits[0] == b'0')
    {
        return None;
    }
    std::str::from_utf8(b).ok()?.parse().ok()
}

fn simple_string(value: &str) -> Vec<u8> {
    format!("+{value}\r\n").into_bytes()
}

fn error_reply(value: &str) -> Vec<u8> {
    format!("-ERR {value}\r\n").into_bytes()
}

fn integer_reply(value: i64) -> Vec<u8> {
    format!(":{value}\r\n").into_bytes()
}

fn bulk_reply(value: &[u8]) -> Vec<u8> {
    let mut response = format!("${}\r\n", value.len()).into_bytes();
    response.extend_from_slice(value);
    response.extend_from_slice(b"\r\n");
    response
}

fn execute_command(args: &[Vec<u8>], store: &Store) -> Vec<u8> {
    let command = args[0].to_ascii_uppercase();
    match command.as_slice() {
        b"PING" => match args.len() {
            1 => simple_string("PONG"),
            2 => bulk_reply(&args[1]),
            _ => error_reply("wrong number of arguments for PING"),
        },
        b"ECHO" if args.len() == 2 => bulk_reply(&args[1]),
        b"ECHO" => error_reply("wrong number of arguments for ECHO"),
        b"SET" if args.len() == 3 => {
            let mut db = store.shard(&args[1]).write().unwrap();
            db.insert(args[1].clone(), args[2].clone());
            simple_string("OK")
        }
        b"SET" => error_reply("usage: SET key value"),
        b"GET" if args.len() == 2 => match store.shard(&args[1]).read().unwrap().get(&args[1]) {
            Some(value) => bulk_reply(value),
            None => b"$-1\r\n".to_vec(),
        },
        b"GET" => error_reply("usage: GET key"),
        b"DEL" if args.len() >= 2 => {
            let deleted = args[1..]
                .iter()
                .filter(|k| store.shard(k).write().unwrap().remove(*k).is_some())
                .count();
            integer_reply(deleted as i64)
        }
        b"DEL" => error_reply("usage: DEL key [key ...]"),
        b"EXISTS" if args.len() >= 2 => {
            let found = args[1..]
                .iter()
                .filter(|k| store.shard(k).read().unwrap().contains_key(*k))
                .count();
            integer_reply(found as i64)
        }
        b"EXISTS" => error_reply("usage: EXISTS key [key ...]"),
        b"INCR" if args.len() == 2 => {
            let mut db = store.shard(&args[1]).write().unwrap();
            let current = match db.get(&args[1]) {
                Some(bytes) => match parse_i64_strict(bytes) {
                    Some(n) => n,
                    None => return error_reply("value is not an integer"),
                },
                None => 0,
            };
            match current.checked_add(1) {
                Some(next) => {
                    db.insert(args[1].clone(), next.to_string().into_bytes());
                    integer_reply(next)
                }
                None => error_reply("integer overflow"),
            }
        }
        b"INCR" => error_reply("usage: INCR key"),
        b"DBSIZE" if args.len() == 1 => integer_reply(
            store
                .shards
                .iter()
                .map(|s| s.read().unwrap().len())
                .sum::<usize>() as i64,
        ),
        b"DBSIZE" => error_reply("wrong number of arguments for DBSIZE"),
        b"FLUSHDB" if args.len() == 1 => {
            store.shards.iter().for_each(|s| s.write().unwrap().clear());
            simple_string("OK")
        }
        b"FLUSHDB" => error_reply("wrong number of arguments for FLUSHDB"),
        _ => error_reply("unknown command"),
    }
}

async fn handle_connection(stream: TcpStream, store: Arc<Store>) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let (read_half, write_half) = stream.into_split();
    let mut conn = Conn::new(read_half, write_half);
    loop {
        match conn.read_command().await {
            Ok(Some(args)) => {
                let reply = execute_command(&args, &store);
                conn.w.write_all(&reply).await?;
            }
            Ok(None) => break,
            Err(error) => {
                let _ = conn.w.write_all(&error_reply("invalid request")).await;
                let _ = conn.w.flush().await;
                eprintln!("Protocol error: {error}");
                return Ok(());
            }
        }
    }
    conn.w.flush().await
}

/// Like Redis: 10,000 clients, or fewer if the open-file limit is lower (32 descriptors kept in reserve).
fn default_max_clients() -> usize {
    let mut lim = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: getrlimit only writes into the struct we pass.
    let ok = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) } == 0;
    let soft = if ok { lim.rlim_cur as usize } else { 1024 };
    10_000.min(soft.saturating_sub(32)).max(1)
}

fn arg(name: &str) -> Option<usize> {
    let args: Vec<String> = std::env::args().collect();
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1))
        .and_then(|v| v.parse().ok())
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let port = arg("--port").unwrap_or(6381);
    let shards = arg("--shards").unwrap_or(16);
    let max_clients = arg("--max-clients").unwrap_or_else(default_max_clients);
    let address = format!("127.0.0.1:{port}");
    let listener = TcpListener::bind(&address).await?;
    let store = Arc::new(Store::new(shards));
    let slots = Arc::new(Semaphore::new(max_clients));
    println!("JKCache V2 listening on {address} ({shards} shards, max {max_clients} clients)");

    loop {
        tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((mut stream, _peer)) => match Arc::clone(&slots).try_acquire_owned() {
                    Ok(permit) => {
                        let store = Arc::clone(&store);
                        tokio::spawn(async move {
                            let _permit = permit;
                            if let Err(error) = handle_connection(stream, store).await {
                                eprintln!("Client error: {error}");
                            }
                        });
                    }
                    Err(_) => {
                        eprintln!("Rejected a client: max {max_clients} clients reached");
                        tokio::spawn(async move {
                            let _ = stream.write_all(b"-ERR max number of clients reached\r\n").await;
                        });
                    }
                },
                Err(error) => {
                    // V1 used `?` here, so one failed accept() ended the whole process.
                    eprintln!("accept() failed, server keeps running: {error}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            },
            _ = tokio::signal::ctrl_c() => {
                println!("Ctrl-C: shutting down");
                return Ok(());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn parse(input: &[u8]) -> io::Result<Vec<Vec<Vec<u8>>>> {
        let mut conn = Conn::new(input, tokio::io::sink());
        let mut out = Vec::new();
        while let Some(cmd) = conn.read_command().await? {
            out.push(cmd);
        }
        Ok(out)
    }

    fn cmd(parts: &[&[u8]]) -> Vec<u8> {
        let mut out = format!("*{}\r\n", parts.len()).into_bytes();
        for p in parts {
            out.extend_from_slice(format!("${}\r\n", p.len()).as_bytes());
            out.extend_from_slice(p);
            out.extend_from_slice(b"\r\n");
        }
        out
    }

    #[tokio::test]
    async fn parses_set_with_crlf_inside_value() {
        let got = parse(&cmd(&[b"SET", b"k", b"a\r\nb"])).await.unwrap();
        assert_eq!(
            got,
            vec![vec![b"SET".to_vec(), b"k".to_vec(), b"a\r\nb".to_vec()]]
        );
    }

    #[tokio::test]
    async fn parses_pipelined_commands() {
        let mut input = cmd(&[b"PING"]);
        input.extend(cmd(&[b"GET", b"k"]));
        assert_eq!(parse(&input).await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn rejects_long_header_without_buffering_it() {
        let mut input = b"*".to_vec();
        input.extend(std::iter::repeat_n(b'1', 10 * 1024 * 1024));
        let err = parse(&input).await.unwrap_err();
        assert_eq!(err.to_string(), "header line too long");
    }

    #[tokio::test]
    async fn rejects_bad_frames() {
        for bad in [
            &b"*0\r\n"[..],
            b"*129\r\n",
            b"*1\r\n$-5\r\n",
            b"*1\r\n$4\r\nPINGxx",
            b"PING\r\n",
            b"*+1\r\n",
        ] {
            assert!(
                parse(bad).await.is_err(),
                "{:?}",
                String::from_utf8_lossy(bad)
            );
        }
        assert!(
            parse(format!("*1\r\n${}\r\n", MAX_BULK_BYTES + 1).as_bytes())
                .await
                .is_err()
        );
    }

    #[test]
    fn strict_incr_parsing() {
        assert_eq!(parse_i64_strict(b"-12"), Some(-12));
        assert_eq!(parse_i64_strict(b"0"), Some(0));
        for bad in [&b"+5"[..], b"007", b" 5", b"", b"-", b"9223372036854775808"] {
            assert_eq!(parse_i64_strict(bad), None);
        }
    }

    #[test]
    fn commands_on_sharded_store() {
        let store = Store::new(16);
        let run = |parts: &[&[u8]]| {
            execute_command(
                &parts.iter().map(|p| p.to_vec()).collect::<Vec<_>>(),
                &store,
            )
        };
        for i in 0..100 {
            assert_eq!(run(&[b"SET", format!("k{i}").as_bytes(), b"v"]), b"+OK\r\n");
        }
        assert_eq!(run(&[b"DBSIZE"]), b":100\r\n");
        assert_eq!(run(&[b"SET", b"\xff\xfe", b"binary key"]), b"+OK\r\n");
        assert_eq!(run(&[b"GET", b"\xff\xfe"]), b"$10\r\nbinary key\r\n");
        assert_eq!(run(&[b"INCR", b"n"]), b":1\r\n");
        assert_eq!(
            run(&[b"SET", b"big", i64::MAX.to_string().as_bytes()]),
            b"+OK\r\n"
        );
        assert_eq!(run(&[b"INCR", b"big"]), b"-ERR integer overflow\r\n");
        assert_eq!(run(&[b"FLUSHDB"]), b"+OK\r\n");
        assert_eq!(run(&[b"DBSIZE"]), b":0\r\n");
    }
}
