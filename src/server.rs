use crate::db::{Db, Entry};
use crate::resp::{Command, InfoParams, Value};
use crate::{resp, server};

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

const MASTER_REPLID: &str = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";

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

    //If the instance is a replica, these additional fields are provided:
    pub master_host: Option<String>,
    pub master_port: Option<usize>,
}

impl ServerInfo {
    pub fn new() -> Self {
        return ServerInfo {
            role: ServerRole::MASTER,
            master_replid: MASTER_REPLID.parse().unwrap(),
            master_repl_offset: 0,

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
            master_replid: MASTER_REPLID.parse().unwrap(),
            master_repl_offset: 0,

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
async fn respond(
    conn: &mut TcpStream,
    mut write_buf: &mut Vec<u8>,
    reply: Value,
) -> Result<(), Error> {
    reply.encode(&mut write_buf)?;
    conn.write_all(&write_buf).await?;
    write_buf.clear();
    Ok(())
}

pub async fn handle_connection(ctx: &mut Context, mut conn: TcpStream) -> io::Result<()> {
    let mut read_buf = [0u8; 1024];
    let mut write_buf: Vec<u8> = Vec::with_capacity(1024);
    loop {
        let n = conn.read(&mut read_buf).await?;
        if (n == 0) {
            break;
        }
        debug!(
            "Client Sent Bytes: {:?}",
            String::from_utf8(Vec::from(&read_buf[..n]))
        );
        match resp::Value::decode(&read_buf[..n]) {
            Ok(Some((value, _consumed))) => match Command::try_from(&value) {
                Command::Ping => {
                    let reply = resp::Value::SimpleString(Vec::from("PONG"));
                    respond(&mut conn, &mut write_buf, reply).await?;
                }
                Command::Echo(response) => {
                    let reply = Value::BulkString(response);
                    respond(&mut conn, &mut write_buf, reply).await?;
                }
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
                    let reply = Value::SimpleString(Vec::from("OK"));
                    respond(&mut conn, &mut write_buf, reply).await?;
                }
                Command::Get(args) => match args.as_slice() {
                    [Value::BulkString(key)] => {
                        let result = ctx.db_handle.get(&key);
                        match result {
                            Ok(val) => match val {
                                Some(value) => {
                                    let reply = Value::BulkString(value.get().into());
                                    respond(&mut conn, &mut write_buf, reply).await?;
                                }
                                None => {
                                    let reply = Value::NullBulkString;
                                    respond(&mut conn, &mut write_buf, reply).await?;
                                }
                            },
                            Err(e) => {
                                error!("Error doing GET: {:?}", e);
                            }
                        }
                    }
                    _ => {
                        error!("GET did not receive enough args: {:?}", args);
                    }
                },
                Command::Info(arg_type) => {
                    //TODO: remove hardcoded value
                    let reply = match arg_type {
                        InfoParams::Replication => {
                            let server_info = &ctx.server_info;
                            server_info.encode()
                        }
                        _ => Value::BulkString(Vec::from("not_implemented")),
                    };
                    respond(&mut conn, &mut write_buf, reply).await?;
                }
                Command::Unsupported => {}
            },
            Ok(None) => {
                //incomplete, needs more bytes
            }
            Err(e) => {
                eprintln!("error decoding the buffer: {:?} {:?}", &read_buf[..n], e);
            }
        }
    }
    Ok(())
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

    //if replica then we must try connecting to master here
    match server_info.role {
        ServerRole::REPLICA => try_replica_master_handshake(server_info).await?
        _ => {}
    }
    Ok((ctx, listener))
}

async fn try_replica_master_handshake(server_info: &ServerInfo) -> Result<(), Box<dyn std::error::Error>> {
    let master_host = server_info.master_host.as_ref().unwrap();
    let master_port = server_info.master_port.as_ref().unwrap();
    let addr = format!("{}:{}", master_host, master_port).parse()?;
    debug!("Replica-Master handshake addr:{}", addr);

    let socket = TcpSocket::new_v4()?;
    let mut conn = socket.connect(addr).await?;
    let mut write_buf: Vec<u8> = Vec::with_capacity(1024);

    let request = Value::Arrays(Vec::from([Value::BulkString(Vec::from("PING"))]));
    respond(&mut conn, &mut write_buf, request).await?;
    Ok(())
}
