use crate::constants;
use crate::db::{Db, Entry};
use crate::resp::{Command, InfoParams, Value};
use crate::{resp, server};

use base64::prelude::*;
use clap::Parser;
use std::io;
use std::io::Error;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tracing::{debug, error, info};
use tracing_subscriber::EnvFilter;

#[derive(Clone)]
pub struct Context {
    pub args: Option<Args>,
    pub db_handle: Db,
    pub server_info: ServerInfo,
}

impl Context {
    pub fn new() -> Context {
        Context {
            db_handle: Db::new(),
            args: None,
            server_info: ServerInfo::new(),
        }
    }

    pub fn with_args(args: Args) -> Context {
        Context {
            db_handle: Db::new(),
            args: Some(args.clone()), //can we remove this copy?
            server_info: ServerInfo::with_args(&args),
        }
    }
}

#[derive(Parser, Debug, Clone)]
#[command(version, about)]
pub struct Args {
    #[arg(short, long, default_value_t = 6379)]
    pub port: usize,

    #[arg(short, long, default_value = "master")]
    pub replicaof: String,

    #[arg(short, long)]
    pub verbose: bool,
}

#[derive(Clone)]
pub enum ServerRole {
    MASTER,
    REPLICA,
}
#[derive(Clone)]
pub struct ServerInfo {
    pub role: ServerRole,
    pub master_replid: String,
    pub master_repl_offset: usize,
    pub port: usize,

    //If the instance is a replica, these additional fields are provided:
    pub master_host: Option<String>,
    pub master_port: Option<usize>,
}

impl ServerInfo {
    pub fn new() -> Self {
        return ServerInfo {
            role: ServerRole::MASTER,
            master_replid: constants::MASTER_REPLID.parse().unwrap(),
            master_repl_offset: 0,
            port: 6379,

            master_host: None,
            master_port: None,
        };
    }

    pub fn with_args(args: &Args) -> ServerInfo {
        let role = match args.replicaof.to_ascii_uppercase().as_str() {
            "MASTER" => ServerRole::MASTER,
            _ => ServerRole::REPLICA,
        };

        let mut server_info = ServerInfo {
            role,
            master_replid: constants::MASTER_REPLID.parse().unwrap(),
            master_repl_offset: 0,
            port: args.port,

            master_host: None,
            master_port: None,
        };

        server_info.try_add_replica_fields(args);
        return server_info;
    }

    fn try_add_replica_fields(&mut self, args: &Args) -> &mut ServerInfo {
        return match self.role {
            ServerRole::MASTER => self,
            ServerRole::REPLICA => {
                let replicaof = &args.replicaof;
                let iter: Vec<_> = replicaof.split(" ").collect();

                match iter.as_slice() {
                    [master_host, master_port] => {
                        let master_port: usize = std::str::from_utf8(master_port.as_ref())
                            .unwrap()
                            .parse()
                            .unwrap_or_default();

                        if (*master_host == "localhost") {
                            self.master_host = Some("127.0.0.1".parse().unwrap());
                        } else {
                            self.master_host = Some(master_host.parse().unwrap());
                        }
                        self.master_port = Some(master_port);
                    }
                    _ => {}
                }
                self
            }
        };
    }

    pub fn encode(&self) -> Value {
        let encoded_role: String = match self.role {
            ServerRole::MASTER => "master".parse().unwrap(),
            ServerRole::REPLICA => "slave".parse().unwrap(),
        };

        let mut response = format!(
            "role:{}\nmaster_replid:{}\nmaster_repl_offset:{}",
            encoded_role, self.master_replid, self.master_repl_offset
        );

        match self.role {
            //todo: extract to a helper
            ServerRole::REPLICA => {
                if let Some(master_host) = self.master_host.as_ref() {
                    response = format!("{}\nmaster_host:{}", response, master_host);
                }

                if let Some(master_port) = self.master_port.as_ref() {
                    response = format!("{}\nmaster_port:{}", response, master_port);
                }
            }
            _ => {}
        }

        return Value::BulkString(Vec::from(response));
    }
}

/*
    1. Encodes a response into the write buffer which is supplied
    2. Writes the write buffer into the socket and awaits
    3. Clears the write buffer once done
*/
async fn send(
    conn: &mut TcpStream,
    mut write_buf: &mut Vec<u8>,
    replies: &[Value],
) -> Result<(), Error> {
    for reply in replies {
        reply.encode(&mut write_buf)?;
    }
    conn.write_all(&write_buf).await?;
    write_buf.clear();
    Ok(())
}

pub async fn handle_connection(ctx: &Context, mut conn: &mut TcpStream) -> io::Result<()> {
    let mut read_buf = [0u8; 1024];
    let mut write_buf: Vec<u8> = Vec::with_capacity(1024);
    let mut replies: Vec<Value> = Vec::new();
    loop {
        let n = conn.read(&mut read_buf).await?;
        if (n == 0) {
            break;
        }
        debug!(
            "Client Sent Bytes: {:?}",
            String::from_utf8(Vec::from(&read_buf[..n]))
        );
        let consumed = handle_request(ctx, &read_buf[..n], &mut replies);
        send(&mut conn, &mut write_buf, replies.as_slice()).await?;
        replies.clear(); //reuse the same response buffer
    }
    Ok(())
}

/// Decode one command from the front of `buf`, execute it, and return the reply
/// plus how many bytes of `buf` the command used.
fn handle_request(ctx: &Context, buf: &[u8], replies: &mut Vec<Value>) -> usize {
    match resp::Value::decode(buf) {
        Ok(Some((value, consumed))) => {
            match Command::try_from(&value) {
                Command::Ping => replies.push(Value::SimpleString(Vec::from("PONG"))),
                Command::Echo(response) => replies.push(Value::BulkString(response)),
                Command::Set(args) => {
                    //revisit the way we handle this. We seem to clone quite a bit
                    match args.as_slice() {
                        [Value::BulkString(key), Value::BulkString(value)] => {
                            if let Err(e) =
                                ctx.db_handle.set(key.to_vec(), Entry::new(value.clone()))
                            {
                                error!("Error doing SET: {:?}", e);
                            }
                        }
                        [
                            Value::BulkString(key),
                            Value::BulkString(value),
                            Value::BulkString(expiry_unit),
                            Value::BulkString(expiry_duration),
                        ] => {
                            let entry = Entry::new(value.clone());
                            let expires_at: Instant = Instant::now();
                            let expiry_duration: u64 = String::from_utf8(expiry_duration.clone())
                                .unwrap()
                                .parse()
                                .unwrap_or(0); //we should probably throw this

                            let expires_at: Instant = Instant::now()
                                + match expiry_unit.to_ascii_uppercase().as_slice() {
                                    b"EX" => Duration::from_secs(expiry_duration),
                                    b"PX" => Duration::from_millis(expiry_duration),
                                    _ => Duration::from_secs(0),
                                };
                            if let Err(e) = ctx
                                .db_handle
                                .set(key.to_vec(), Entry::with_expiry(value.clone(), expires_at))
                            {
                                error!("Error doing SET: {:?}", e);
                            }
                        }
                        _ => {
                            error!("SET did not receive enough args: {:?}", args);
                        }
                    }
                    replies.push(Value::SimpleString(Vec::from("OK")));
                }
                Command::Get(args) => match args.as_slice() {
                    [Value::BulkString(key)] => match ctx.db_handle.get(&key) {
                        Ok(Some(value)) => replies.push(Value::BulkString(value.get().into())),
                        Ok(None) => replies.push(Value::NullBulkString),
                        Err(e) => {
                            error!("Error doing GET: {:?}", e);
                            replies.push(Value::SimpleString(Vec::from("error")));
                        }
                    },
                    _ => {
                        error!("GET did not receive enough args: {:?}", args);
                        replies.push(Value::SimpleString(Vec::from("error")));
                    }
                },
                Command::Info(arg_type) => match arg_type {
                    InfoParams::Replication => {
                        let server_info = &ctx.server_info;
                        replies.push(server_info.encode());
                    }
                    _ => replies.push(Value::SimpleString(Vec::from("error"))),
                },
                Command::ReplConf => replies.push(Value::SimpleString(Vec::from("OK"))),
                Command::Psync(_, _) => {
                    replies.push(Value::SimpleString(Vec::from(format!(
                        "FULLRESYNC {} 0",
                        ctx.server_info.master_replid
                    ))));
                    // Reply with a RDB file
                    let rdb_file_bytes = BASE64_STANDARD.decode(constants::EMPTY_RDB_FILE).unwrap();
                    replies.push(Value::RdbFile(rdb_file_bytes));
                }
                Command::Unsupported => replies.push(Value::SimpleString(Vec::from("error"))),
            }
            consumed
        }
        Ok(None) => {
            //incomplete, needs more bytes
            replies.push(Value::SimpleString(Vec::from("error")));
            buf.len()
        }
        Err(e) => {
            eprintln!("error decoding the buffer: {:?} {:?}", buf, e);
            replies.push(Value::SimpleString(Vec::from("error")));
            buf.len()
        }
    }
}

pub async fn init_server() -> Result<(Context, TcpListener), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("debug")),
        )
        .init();

    let args = Args::parse();
    let ctx = Context::with_args(args);
    let server_info = &ctx.server_info;

    let addr = format!("127.0.0.1:{}", ctx.args.as_ref().unwrap().port);
    let listener = TcpListener::bind(addr).await?;
    info!("Listening on port {}\n", ctx.args.as_ref().unwrap().port);

    match server_info.role {
        ServerRole::REPLICA => try_replica_master_handshake(&ctx).await?,
        _ => {}
    }
    Ok((ctx, listener))
}

async fn try_replica_master_handshake(ctx: &Context) -> Result<(), Box<dyn std::error::Error>> {
    let server_info = &ctx.server_info;
    let master_host = server_info.master_host.as_ref().unwrap();
    let master_port = server_info.master_port.as_ref().unwrap();
    let addr = format!("{}:{}", master_host, master_port).parse()?;
    debug!("Replica-Master handshake addr:{}", addr);

    let socket = TcpSocket::new_v4()?;
    let mut stream = socket.connect(addr).await?;
    let mut read_buf = [0u8; 1024];
    let mut write_buf: Vec<u8> = Vec::with_capacity(1024);
    let mut replies = Vec::new(); //reuses across each request

    // handshake-1
    let request = [Value::Arrays(Vec::from([Value::BulkString(Vec::from(
        "PING",
    ))]))];
    send(&mut stream, &mut write_buf, &request).await?;

    //wait for response-1
    read(ctx, &mut stream, &mut read_buf, &mut replies).await?; // PONG
    replies.clear();

    // handshake-2a
    let request = [Value::Arrays(Vec::from([
        Value::BulkString(Vec::from("REPLCONF")),
        Value::BulkString(Vec::from("listening-port")),
        Value::BulkString(Vec::from(server_info.port.to_string())),
    ]))];
    send(&mut stream, &mut write_buf, &request).await?;

    //wait for response-2a
    read(ctx, &mut stream, &mut read_buf, &mut replies).await?; // OK
    replies.clear();

    // handshake-2b
    let request = [Value::Arrays(Vec::from([
        Value::BulkString(Vec::from("REPLCONF")),
        Value::BulkString(Vec::from("capa")),
        Value::BulkString(Vec::from("psync2")),
    ]))];
    send(&mut stream, &mut write_buf, &request).await?;

    //wait for response-2b
    read(ctx, &mut stream, &mut read_buf, &mut replies).await?; // OK
    replies.clear();

    // handshake-3
    let request = [Value::Arrays(Vec::from([
        Value::BulkString(Vec::from("PSYNC")),
        Value::BulkString(Vec::from("?")),
        Value::BulkString(Vec::from("-1")),
    ]))];
    send(&mut stream, &mut write_buf, &request).await?;

    //wait for response-3
    read(ctx, &mut stream, &mut read_buf, &mut replies).await?; // FULLRESYNC
    Ok(())
}

async fn read(
    ctx: &Context,
    stream: &mut TcpStream,
    read_buf: &mut [u8; 1024],
    replies: &mut Vec<Value>,
) -> Result<(), Box<dyn std::error::Error>> {
    let n = stream.read(read_buf).await?;
    let read_buf_view = &read_buf[..n];
    let mut pos = 0;

    debug!(
        "response from master on handshake: {:?}",
        std::str::from_utf8(&read_buf[..n]),
    );

    while pos < n {
        let consumed = handle_request(ctx, &read_buf_view[pos..n], replies);
        pos += consumed;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn piggybacking_two_response() {
        // Two pipelined PINGs arriving in a single read.
        let input = b"*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n";
        let ctx = Context::new();
        let mut pos = 0; // cursor: where the next command starts
        let mut replies = Vec::new();

        // First command.
        let consumed = handle_request(&ctx, &input[pos..], &mut replies);
        assert_eq!(
            *replies.get(0).unwrap(),
            Value::SimpleString(Vec::from("PONG"))
        );
        assert_eq!(consumed, 14);
        pos += consumed;

        let consumed = handle_request(&ctx, &input[pos..], &mut replies);
        assert_eq!(
            *replies.get(0).unwrap(),
            Value::SimpleString(Vec::from("PONG"))
        );
        pos += consumed;

        assert_eq!(
            pos,
            input.len(),
            "both commands should consume the whole input"
        );
    }
}
