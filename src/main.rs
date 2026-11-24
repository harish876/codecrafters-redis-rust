#![allow(unused_imports)]

pub mod resp;

use crate::resp::{Command, Value};

use std::io;
use std::io::{Error, Read, Write};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::net::TcpStream;

use tracing::{debug, info, instrument};
use tracing_subscriber::{EnvFilter, fmt};

async fn handle_connection(mut conn: TcpStream) -> io::Result<()> {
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
                Some(Command::PING) => {
                    let cmd = resp::Value::SimpleString("PONG".to_string());
                    cmd.encode(&mut write_buf)?;
                    conn.write_all(&write_buf).await?;
                    write_buf.clear();
                }
                Some(Command::ECHO(response)) => {
                    let reply = Value::BulkString(response);
                    reply.encode(&mut write_buf)?;
                    conn.write_all(&write_buf).await?;
                    write_buf.clear();
                }
                None => {}
                _ => {}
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

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("debug")),
        )
        .init();

    let listener = TcpListener::bind("127.0.0.1:6379").await?;
    info!("Listening on port 6379\n");

    loop {
        let (stream, _) = listener.accept().await?;
        tokio::spawn(async move {
            if let Err(e) = handle_connection(stream).await {
                eprintln!("connection error: {e}");
            }
        });
    }
}
