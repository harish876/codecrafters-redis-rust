#![allow(unused_imports)]

mod constants;
pub mod db;
pub mod resp;
pub mod server;

use crate::db::{Db, Entry};
use crate::resp::{Command, InfoParams, Value};
use crate::server::{Args, Context};

use std::io;
use tokio::net::TcpListener;
use tokio::net::TcpStream;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (ctx, listener) = server::init_server().await?;

    loop {
        let (mut stream, _) = listener.accept().await?;
        let mut ctx_handle = ctx.clone();
        tokio::spawn(async move {
            if let Err(e) = server::handle_connection(&mut ctx_handle, &mut stream).await {
                eprintln!("connection error: {e}");
            }
        });
    }
}
