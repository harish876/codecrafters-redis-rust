use crate::command;
use crate::command::Command;
use crate::constants;
use crate::db::{Db, Entry};
use crate::resp::Value;
use crate::{resp, server};

use clap::Parser;
use std::io;
use std::io::Error;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::mpsc;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::error::SendError;
use tracing::{debug, error, info};
use tracing_subscriber::EnvFilter;

#[derive(Clone)]
pub struct Context {
    pub args: Option<Args>,
    pub db_handle: Db,
    pub server_info: ServerInfo,
    pub replicas: Arc<Mutex<Vec<mpsc::UnboundedSender<Value>>>>,
}

impl Context {
    pub fn new() -> Context {
        Context {
            db_handle: Db::new(),
            args: None,
            server_info: ServerInfo::new(),
            replicas: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn with_args(args: Args) -> Context {
        Context {
            db_handle: Db::new(),
            args: Some(args.clone()), //can we remove this copy?
            server_info: ServerInfo::with_args(&args),
            replicas: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn add_replica(&self, tx: mpsc::UnboundedSender<Value>) {
        match self.server_info.role {
            ServerRole::REPLICA => {}
            ServerRole::MASTER => {
                //TODO: append replica information here
                self.replicas.lock().unwrap().push(tx);
            }
        }
    }

    pub fn propagate(&self, value: Value) {
        self.replicas
            .lock()
            .unwrap()
            .retain(|tx| tx.send(value.clone()).is_ok());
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

/// Decode one command from the front of `buf`, execute it, and return the reply
/// plus how many bytes of `buf` the command used.
/// TODO: error handling here
fn handle_request(ctx: &Context, buf: &[u8], replies: &mut Vec<Value>) -> (usize, bool) {
    match resp::Value::decode(buf) {
        Ok(Some((value, consumed))) => {
            let cmd = Command::try_from(&value);
            let should_forward = cmd.should_forward();
            match cmd {
                Command::Ping => command::handle_ping(replies),
                Command::Echo(response) => command::handle_echo(replies, response),
                Command::Set(args) => command::handle_set(ctx, replies, args),
                Command::Get(args) => command::handle_get(ctx, replies, args),
                Command::Info(arg_type) => command::handle_info(ctx, replies, arg_type),
                Command::ReplConf(cmd) => command::handle_replconf(&cmd, replies),
                Command::Psync(_, _) => {
                    command::handle_psync(ctx, replies);
                    return (consumed, true);
                }
                Command::Unsupported => command::handle_unsupported(replies),
            }
            if should_forward {
                ctx.propagate(value);
            }

            (consumed, false)
        }
        Ok(None) => {
            //incomplete, needs more bytes
            (0, false)
        }
        Err(e) => {
            error!("error decoding the buffer: {:?} {:?}", buf, e);
            //replies.push(Value::SimpleString(Vec::from("error")));
            (buf.len(), false)
        }
    }
}

pub async fn init_server() -> Result<(), Box<dyn std::error::Error>> {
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
        ServerRole::REPLICA => {
            let mut ctx_handle = ctx.clone();
            tokio::spawn(async move {
                if let Err(e) = server::establish_and_serve_master_connection(&mut ctx_handle).await
                {
                    eprintln!("connection error at replica: {e}");
                }
            });
        }
        ServerRole::MASTER => {}
    }
    loop {
        let (mut stream, _) = listener.accept().await?;
        let mut ctx_handle = ctx.clone();
        tokio::spawn(async move {
            if let Err(e) = server::serve_client_connection(&mut ctx_handle, &mut stream).await {
                eprintln!("connection error: {e}");
            }
        });
    }
}

pub async fn serve_client_connection(ctx: &Context, mut conn: &mut TcpStream) -> io::Result<()> {
    let mut read_buf: Vec<u8> = Vec::new();
    let mut write_buf: Vec<u8> = Vec::with_capacity(1024);
    let mut replies: Vec<Value> = Vec::new();

    loop {
        let n = conn.read_buf(&mut read_buf).await?;
        if (n == 0) {
            break;
        }
        debug!("Client Sent Bytes: {:?}", read_buf.escape_ascii());

        let mut is_replica_master_connected = false;
        loop {
            let (consumed, is_master_connected) = handle_request(ctx, &read_buf, &mut replies);
            if (consumed == 0) {
                break;
            }
            read_buf.drain(..consumed);
            is_replica_master_connected |= is_master_connected;
        }

        let replica_rx = if is_replica_master_connected {
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<Value>();
            ctx.add_replica(tx);
            Some(rx)
        } else {
            None
        };

        send(&mut conn, &mut write_buf, replies.as_slice()).await?;
        replies.clear(); //reuse the same response buffer

        if let Some(rx) = replica_rx {
            forward_to_replica(&mut conn, &mut write_buf, rx).await?;
        }
    }
    Ok(())
}

async fn forward_to_replica(
    conn: &mut TcpStream,
    mut write_buf: &mut Vec<u8>,
    mut rx: UnboundedReceiver<Value>,
) -> Result<(), Error> {
    while let Some(val) = rx.recv().await {
        val.encode(&mut write_buf)?;
        conn.write_all(&write_buf).await?;
        write_buf.clear();
    }
    Ok(())
}

async fn establish_and_serve_master_connection(
    ctx: &Context,
) -> Result<(), Box<dyn std::error::Error>> {
    let server_info = &ctx.server_info;
    let master_host = server_info.master_host.as_ref().unwrap();
    let master_port = server_info.master_port.as_ref().unwrap();
    let addr = format!("{}:{}", master_host, master_port).parse()?;
    debug!("Replica-Master handshake addr:{}", addr);

    let socket = TcpSocket::new_v4()?;
    let mut stream = socket.connect(addr).await?;
    let mut read_buf: Vec<u8> = Vec::new();
    let mut write_buf: Vec<u8> = Vec::with_capacity(1024);

    handshake(ctx, server_info, &mut stream, &mut read_buf, &mut write_buf).await?;

    //listening for messages from master here
    let mut replies: Vec<Value> = Vec::new();
    loop {
        loop {
            let (consumed, _) = handle_request(ctx, &read_buf, &mut replies);
            if consumed == 0 {
                break;
            }
            debug!(
                "request from master on handle_replica_master_connection: {:?}",
                std::str::from_utf8(&read_buf)
            ); //converting to utf8 here is wrong
            read_buf.drain(..consumed);
        }
        send(&mut stream, &mut write_buf, &replies).await?;
        replies.clear(); // don't reply to the master

        if stream.read_buf(&mut read_buf).await? == 0 {
            return Ok(()); // master closed the connection
        }
    }

    Ok(())
}

async fn handshake(
    ctx: &Context,
    server_info: &ServerInfo,
    mut stream: &mut TcpStream,
    mut read_buf: &mut Vec<u8>,
    mut write_buf: &mut Vec<u8>,
) -> Result<(), Box<dyn std::error::Error>> {
    // handshake-1
    let request = [Value::Arrays(Vec::from([Value::BulkString(Vec::from(
        "PING",
    ))]))];
    send(&mut stream, &mut write_buf, &request).await?;

    //wait for response-1
    let _reply = read_reply(ctx, &mut stream, &mut read_buf).await?; // PONG

    // handshake-2a
    let request = [Value::Arrays(Vec::from([
        Value::BulkString(Vec::from("REPLCONF")),
        Value::BulkString(Vec::from("listening-port")),
        Value::BulkString(Vec::from(server_info.port.to_string())),
    ]))];
    send(&mut stream, &mut write_buf, &request).await?;

    //wait for response-2a
    let _reply = read_reply(ctx, &mut stream, &mut read_buf).await?; // OK

    // handshake-2b
    let request = [Value::Arrays(Vec::from([
        Value::BulkString(Vec::from("REPLCONF")),
        Value::BulkString(Vec::from("capa")),
        Value::BulkString(Vec::from("psync2")),
    ]))];
    send(&mut stream, &mut write_buf, &request).await?;

    //wait for response-2b
    let _reply = read_reply(ctx, &mut stream, &mut read_buf).await?; // OK

    // handshake-3
    let request = [Value::Arrays(Vec::from([
        Value::BulkString(Vec::from("PSYNC")),
        Value::BulkString(Vec::from("?")),
        Value::BulkString(Vec::from("-1")),
    ]))];
    send(&mut stream, &mut write_buf, &request).await?;

    //wait for response-3
    let _reply = read_reply(ctx, &mut stream, &mut read_buf).await?;
    let _reply = read_rdb(ctx, &mut stream, &mut read_buf).await?;
    Ok(())
}

async fn read_reply(
    _ctx: &Context,
    stream: &mut TcpStream,
    read_buf: &mut Vec<u8>,
) -> io::Result<Value> {
    loop {
        debug!(
            "response from master on handshake read_reply: {:?}",
            std::str::from_utf8(read_buf),
        );

        match Value::decode(&read_buf) {
            Ok(Some((request, consumed))) => {
                read_buf.drain(..consumed);
                return Ok(request);
            }
            Ok(None) => {}
            Err(e) => return Err(io::Error::new(io::ErrorKind::InvalidData, format!("{e:?}"))),
        }

        if stream.read_buf(read_buf).await? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
    }
}

async fn read_rdb(
    _ctx: &Context,
    stream: &mut TcpStream,
    read_buf: &mut Vec<u8>,
) -> io::Result<Value> {
    loop {
        debug!(
            "response length from master on handshake read_reply: {}",
            read_buf.len(),
        );
        //read the rdb string after the $ prefix, similar to pos+1
        match Value::decode_rdb_string(&read_buf) {
            Ok(Some((request, consumed))) => {
                read_buf.drain(..consumed);

                let mut scratch: Vec<u8> = Vec::new();
                request.encode(&mut scratch)?;
                debug!("Request at reply_rdb: {:?} {}", scratch, scratch.len());
                scratch.clear();

                return Ok(request); //read till a valid reply pattern right
            }
            Ok(None) => {
                debug!("Skipping since we dont have enough bytes");
            }
            Err(e) => return Err(io::Error::new(io::ErrorKind::InvalidData, format!("{e:?}"))),
        }

        if stream.read_buf(read_buf).await? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
    }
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
        let (consumed, _) = handle_request(&ctx, &input[pos..], &mut replies);
        assert_eq!(
            *replies.get(0).unwrap(),
            Value::SimpleString(Vec::from("PONG"))
        );
        assert_eq!(consumed, 14);
        pos += consumed;

        let (consumed, _) = handle_request(&ctx, &input[pos..], &mut replies);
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
