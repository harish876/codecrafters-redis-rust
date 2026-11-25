#![allow(unused_imports)]

pub mod db;
pub mod resp;

use crate::db::{Db, Entry};
use crate::resp::{Command, InfoArgType, Value};

use std::io;
use std::io::{Error, Read, Write};
use std::ops::Add;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::net::TcpStream;

use clap::Parser;
use tracing::{debug, error, info, instrument};
use tracing_subscriber::{EnvFilter, fmt};

#[derive(Clone)]
pub struct Context {
    pub args: Option<Args>,
    pub db_handle: Db,
}

impl Context {
    fn new() -> Context {
        Context {
            db_handle: Db::new(),
            args: None,
        }
    }

    fn with_args(args: Args) -> Context {
        Context {
            db_handle: Db::new(),
            args: Some(args.clone()), //can we remove this copy?
        }
    }
}

async fn handle_connection(ctx: &mut Context, mut conn: TcpStream) -> io::Result<()> {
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
                Command::PING => {
                    let reply = resp::Value::SimpleString(Vec::from("PONG"));
                    respond(&mut conn, &mut write_buf, reply).await?;
                }
                Command::ECHO(response) => {
                    let reply = Value::BulkString(response);
                    respond(&mut conn, &mut write_buf, reply).await?;
                }
                Command::SET(args) => {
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
                Command::GET(args) => match args.as_slice() {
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
                Command::INFO(arg_type) => {
                    //TODO: remove hardcoded value
                    let reply = match arg_type {
                        InfoArgType::Replication => {
                            let role = match ctx
                                .args
                                .as_ref()
                                .unwrap()
                                .replicaof
                                .to_ascii_uppercase()
                                .as_str()
                            {
                                "MASTER" => "master",
                                _ => "slave",
                            };
                            Value::BulkString(Vec::from(format!("role:{}", role)))
                        }
                        _ => Value::BulkString(Vec::from("not_implemented")),
                    };
                    respond(&mut conn, &mut write_buf, reply).await?;
                }
                Command::UNSUPPORTED => {}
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

#[derive(Parser, Debug, Clone)]
#[command(version, about)]
pub struct Args {
    #[arg(short, long, default_value_t = 6379)]
    port: usize,

    #[arg(short, long, default_value = "master")]
    replicaof: String,

    #[arg(short, long)]
    verbose: bool,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("debug")),
        )
        .init();

    let args = Args::parse();
    let ctx = &Context::with_args(args);

    let addr = format!("127.0.0.1:{}", ctx.args.as_ref().unwrap().port);
    let listener = TcpListener::bind(addr).await?;
    info!("Listening on port {}\n", ctx.args.as_ref().unwrap().port);

    loop {
        let (stream, _) = listener.accept().await?;
        let mut ctx_handle = ctx.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_connection(&mut ctx_handle, stream).await {
                eprintln!("connection error: {e}");
            }
        });
    }
}
