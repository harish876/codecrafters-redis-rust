#![allow(unused_imports)]

pub mod db;
pub mod resp;

use crate::resp::{Command, Value};

use std::io;
use std::io::{Error, Read, Write};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::net::TcpStream;

use crate::db::Db;
use tracing::{debug, error, info, instrument};
use tracing_subscriber::{EnvFilter, fmt};

#[derive(Clone)]
pub struct Context {
    pub db_handle: Db,
}

impl Context {
    fn new() -> Context {
        Context {
            db_handle: Db::new(),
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
                    match args.as_slice() {
                        [
                            Value::BulkString(key),
                            Value::BulkString(value),
                            _options @ ..,
                        ] => {
                            if let Err(e) = ctx.db_handle.set(key.to_vec(), value.to_vec()) {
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
                    [Value::BulkString(key), _options @ ..] => {
                        let result = ctx.db_handle.get(&key);
                        match result {
                            Ok(val) => match val {
                                Some(value) => {
                                    let reply = Value::BulkString(value.into());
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

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("debug")),
        )
        .init();

    let ctx = Context::new();

    let listener = TcpListener::bind("127.0.0.1:6379").await?;
    info!("Listening on port 6379\n");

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
