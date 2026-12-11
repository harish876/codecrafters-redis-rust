#![allow(unused_imports)]
pub mod aof;
pub mod command;
pub mod constants;
pub mod db;
pub mod rdb;
pub mod resp;
pub mod server;

use crate::db::{Db, Entry};
use crate::resp::Value;
use crate::server::{Args, Context};

use std::io;
use tokio::net::TcpListener;
use tokio::net::TcpStream;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    server::init_server().await?;
    Ok(())
}
