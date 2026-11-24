#![allow(unused_imports)]

pub mod resp;

use crate::resp::{Command, Value};
use std::io;
use std::io::{Error, Read, Write};
use std::net::TcpListener;
use std::net::TcpStream;

fn handle_connection(mut conn: TcpStream) -> io::Result<()> {
    let mut buf = [0u8; 1024];
    loop {
        let n = conn.read(&mut buf)?;
        if (n == 0) {
            continue;
        }
        eprintln!(
            "Client Sent Bytes: {:?}",
            String::from_utf8(Vec::from(&buf[..n]))
        );
        match resp::Value::decode(&buf[..n]) {
            Ok(Some(value)) => match Command::try_from(value) {
                Some(Command::PING) => {
                    let cmd = resp::Value::SimpleString("PONG".to_string());
                    cmd.encode(&mut conn)?;
                }
                None => {}
            },
            Ok(None) => {
                //incomplete, needs more bytes
            }
            Err(e) => {
                eprintln!("error: {:?}", e);
            }
        }
    }
}

fn handle_stream(stream: Result<TcpStream, Error>) {
    match stream {
        Ok(conn) => {
            if let Err(e) = handle_connection(conn) {
                eprintln!("error: {}", e);
            }
        }
        Err(e) => {
            eprintln!("error: {}", e);
        }
    }
}

fn main() {
    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();

    for stream in listener.incoming() {
        handle_stream(stream);
    }
}
