use crate::command;
use crate::command::Command;
use crate::constants;
use crate::db::{Db, Entry};
use crate::resp::Value;
use crate::{resp, server};

use clap::Parser;
use std::io;
use std::io::Error;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::error::SendError;
use tokio::sync::{Notify, mpsc};
use tokio::time::{sleep, timeout as tokio_timeout};
use tracing::{debug, error, info};
use tracing_subscriber::EnvFilter;

#[derive(Clone)]
pub struct Context {
    pub args: Option<Args>,
    pub db_handle: Db,
    pub server_info: ServerInfo,
    pub replicas: Arc<Mutex<Vec<mpsc::UnboundedSender<Value>>>>,

    pub repl_offset: Arc<AtomicUsize>, //only used by replica
    pub master_write_offset: Arc<AtomicUsize>, //only used by replica

    pub wait_notifier: Arc<Notify>,
}

impl Context {
    pub fn new() -> Context {
        Context {
            db_handle: Db::new(),
            args: None,
            server_info: ServerInfo::new(),
            replicas: Arc::new(Mutex::new(Vec::new())),

            repl_offset: Arc::new(AtomicUsize::new(0)),
            master_write_offset: Arc::new(AtomicUsize::new(0)),

            wait_notifier: Arc::new(Notify::new()),
        }
    }

    pub fn with_args(args: Args) -> Context {
        Context {
            db_handle: Db::new(),
            args: Some(args.clone()), //can we remove this copy?
            server_info: ServerInfo::with_args(&args),
            replicas: Arc::new(Mutex::new(Vec::new())),

            repl_offset: Arc::new(AtomicUsize::new(0)),
            master_write_offset: Arc::new(AtomicUsize::new(0)),

            wait_notifier: Arc::new(Notify::new()),
        }
    }

    pub fn add_replica(&self, tx: mpsc::UnboundedSender<Value>) {
        match self.server_info.role {
            Role::Replica { .. } => {}
            Role::Master => {
                self.replicas.lock().unwrap().push(tx);
            }
        }
    }

    pub fn propagate(&self, value: Value) {
        let mut scratch = Vec::new();
        if let Err(_) = value.encode(&mut scratch) {
            //todo:process unable to encode errors. This will not happen since we just encoded it
        }
        self.master_write_offset
            .fetch_add(scratch.len(), Ordering::SeqCst);

        //so tracking how many write command bytes the master sent for wait to use later.
        //which would be replica's ACK <val> where val >= self.master_write_offset

        self.replicas
            .lock()
            .unwrap()
            .retain(|tx| tx.send(value.clone()).is_ok());
    }

    pub fn is_replica(&self) -> bool {
        matches!(self.server_info.role, Role::Replica { .. })
    }
}

#[derive(Parser, Debug, Clone)]
#[command(version, about)]
pub struct Args {
    #[arg(short, long, default_value_t = 6379)]
    pub port: u16,

    #[arg(short, long, default_value = "master")]
    pub replicaof: String,

    #[arg(short, long)]
    pub verbose: bool,
}

/// Static, per-process server configuration. Built once at startup, never mutated.
#[derive(Clone)]
pub struct ServerInfo {
    pub port: u16,
    pub master_replid: String,
    pub master_repl_offset: usize,
    pub role: Role,
}

/// What this server is. Replica-only data lives inside the `Replica` variant,
/// so it can only be reached after checking the role.
#[derive(Clone)]
pub enum Role {
    Master,
    Replica {
        master_host: String,
        master_port: u16,
    },
}

impl ServerInfo {
    pub fn new() -> Self {
        ServerInfo {
            port: 6379,
            master_replid: constants::MASTER_REPLID.to_string(),
            master_repl_offset: 0,
            role: Role::Master,
        }
    }

    pub fn with_args(args: &Args) -> ServerInfo {
        let role = match args.replicaof.to_ascii_uppercase().as_str() {
            "MASTER" => Role::Master,
            //replicaof recieves a "host port" arg line
            _ => Role::replica_from_arg(&args.replicaof)
                .expect("--replicaof must be \"<host> <port>\""),
        };
        ServerInfo {
            port: args.port,
            master_replid: constants::MASTER_REPLID.to_string(),
            master_repl_offset: 0,
            role,
        }
    }

    pub fn encode(&self) -> Value {
        let role = match self.role {
            Role::Master => "master",
            Role::Replica { .. } => "slave",
        };
        let mut response = format!(
            "role:{}\nmaster_replid:{}\nmaster_repl_offset:{}",
            role, self.master_replid, self.master_repl_offset
        );
        if let Role::Replica {
            master_host,
            master_port,
            ..
        } = &self.role
        {
            response = format!(
                "{}\nmaster_host:{}\nmaster_port:{}",
                response, master_host, master_port
            );
        }
        Value::BulkString(Vec::from(response))
    }
}

impl Role {
    /// Parse a `--replicaof "<host> <port>"` argument.
    fn replica_from_arg(replicaof: &str) -> Option<Role> {
        let parts: Vec<&str> = replicaof.split(' ').collect();
        match parts.as_slice() {
            [master_host, master_port] => {
                let master_port: u16 = master_port.parse().unwrap_or_default();
                let master_host = if *master_host == "localhost" {
                    "127.0.0.1".to_string()
                } else {
                    master_host.to_string()
                };
                Some(Role::Replica {
                    master_host,
                    master_port,
                })
            }
            _ => None,
        }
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
    debug_response: bool,
) -> Result<(), Error> {
    for reply in replies {
        reply.encode(&mut write_buf)?;
    }
    if (debug_response) {
        debug!("Debug Response: {:?}", std::str::from_utf8(&write_buf));
    }
    conn.write_all(&write_buf).await?;
    write_buf.clear();
    Ok(())
}

//There are scenarios where the action of a request needs to be taken outside this sync block
//Like psync involves creating a
pub enum HandleRequestAction {
    None,
    IsReplicaMasterConnected,
    Wait {
        num_replicas: usize,
        timeout: Duration,
    },
}

/// Decode one command from the front of `buf`, execute it, and return the reply
/// plus how many bytes of `buf` the command used.
/// TODO: error handling here
fn handle_request(
    ctx: &Context,
    buf: &[u8],
    replies: &mut Vec<Value>,
) -> (usize, HandleRequestAction) {
    match resp::Value::decode(buf) {
        Ok(Some((value, consumed))) => {
            let cmd = Command::try_from(&value);
            let should_forward = cmd.is_write();
            match cmd {
                Command::Ping => command::handle_ping(ctx, replies),
                Command::Echo(response) => command::handle_echo(replies, response),
                Command::Set(args) => command::handle_set(ctx, replies, args),
                Command::Get(args) => command::handle_get(ctx, replies, args),
                Command::Info(arg_type) => command::handle_info(ctx, replies, arg_type),
                Command::ReplConf(cmd) => command::handle_replconf(ctx, &cmd, replies),
                Command::Psync(_, _) => {
                    command::handle_psync(ctx, replies);
                    return (consumed, HandleRequestAction::IsReplicaMasterConnected);
                }
                Command::Wait {
                    num_replicas,
                    timeout,
                } => {
                    return (
                        consumed,
                        HandleRequestAction::Wait {
                            num_replicas,
                            timeout,
                        },
                    );
                }
                _ => command::handle_unsupported(replies),
            }
            if should_forward {
                ctx.propagate(value);
            }

            (consumed, HandleRequestAction::None)
        }
        Ok(None) => {
            //incomplete, needs more bytes
            (0, HandleRequestAction::None)
        }
        Err(e) => {
            error!("error decoding the buffer: {:?} {:?}", buf, e);
            //replies.push(Value::SimpleString(Vec::from("error")));
            (buf.len(), HandleRequestAction::None)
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
        Role::Replica { .. } => {
            let mut ctx_handle = ctx.clone();
            tokio::spawn(async move {
                //INTERNAL REPLICA<->MASTER INTERNAL CONNECTION
                if let Err(e) = server::establish_and_serve_master_connection(&mut ctx_handle).await
                {
                    eprintln!("connection error at replica: {e}");
                }
            });
        }
        Role::Master => {}
    }

    //PUBLIC/PRIVATE INBOUND CONNECTIONS
    loop {
        let (mut stream, _) = listener.accept().await?;
        let mut ctx_handle = ctx.clone();
        tokio::spawn(async move {
            if let Err(e) = server::serve_connection(&mut ctx_handle, &mut stream).await {
                eprintln!("connection error: {e}");
            }
        });
    }
}

pub fn is_internal_connection(ctx: &Context, conn: &TcpStream) -> bool {
    let server_info = &ctx.server_info;
    let peer_addr = conn.peer_addr().unwrap(); //this could throw

    let peer_port = peer_addr.port();
    let peer_host = peer_addr.ip().to_string();

    match &server_info.role {
        Role::Replica {
            master_host,
            master_port,
            ..
        } => {
            return master_host == &peer_host && *master_port == peer_port;
        }
        _ => {}
    }

    return false;
}
enum ClientEnd {
    Disconnected,
    BecameReplica(UnboundedReceiver<Value>),
}

pub async fn serve_connection(ctx: &Context, conn: &mut TcpStream) -> io::Result<()> {
    match serve_as_client(ctx, conn).await? {
        ClientEnd::Disconnected => Ok(()),
        ClientEnd::BecameReplica(rx) => serve_as_replica(conn, rx).await,
    }
}

async fn serve_as_client(ctx: &Context, conn: &mut TcpStream) -> io::Result<ClientEnd> {
    let mut read_buf: Vec<u8> = Vec::new();
    let mut write_buf: Vec<u8> = Vec::with_capacity(1024);
    let mut replies: Vec<Value> = Vec::new();

    // let is_internal_connection = is_internal_connection(ctx, conn); //TODO use this for some logic splitting between external and internal cmds
    // debug!("Is Internal Connection: {}", is_internal_connection,);

    loop {
        let n = conn.read_buf(&mut read_buf).await?;
        if n == 0 {
            return Ok(ClientEnd::Disconnected);
        }
        debug!("Client Sent Bytes: {:?}", std::str::from_utf8(&read_buf));

        let mut request_action = HandleRequestAction::None;
        loop {
            let (consumed, action) = handle_request(ctx, &read_buf, &mut replies);
            if consumed == 0 {
                break; // nothing complete left: wait for more bytes
            }
            read_buf.drain(..consumed);
            if !matches!(action, HandleRequestAction::None) {
                request_action = action;
            }
        }

        // 2. Act on it, before sending.
        let replica_rx = match request_action {
            HandleRequestAction::None => None,
            HandleRequestAction::IsReplicaMasterConnected => {
                // Register BEFORE sending FULLRESYNC + RDB, so no write in between is missed.
                let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<Value>();
                ctx.add_replica(tx);
                Some(rx)
            }
            HandleRequestAction::Wait {
                num_replicas,
                timeout,
            } => {
                // calls handle_wait
                // which will spawn a task and wait for replicas to notify it
                // each notification success to be counted is recieved_val >= master_write_offset
                // the returned future blocks
                debug!("HandleRequestAction::Wait {} {:?}", num_replicas, timeout);
                let value =
                    match tokio_timeout(timeout, command::handle_wait(ctx, num_replicas)).await {
                        Ok(count) => {
                            info!("Task succeeded: {:?}", count);
                            count
                        }
                        Err(_) => {
                            let value = error!("Task timed out after {:?}", timeout);
                            ctx.replicas.lock().unwrap().len() as i64
                        }
                    };
                replies.push(Value::Integer(value as i64));
                None
            }
        };

        // 3. Send every reply from this batch in one write.
        send(conn, &mut write_buf, replies.as_slice(), false).await?;
        replies.clear(); //reuse the same response buffer

        // 4. PSYNC answered: hand the connection over to the replica phase.
        if let Some(rx) = replica_rx {
            return Ok(ClientEnd::BecameReplica(rx));
        }
    }
}

async fn serve_as_replica(
    conn: &mut TcpStream,
    mut rx: UnboundedReceiver<Value>,
) -> io::Result<()> {
    let mut write_buf: Vec<u8> = Vec::with_capacity(1024);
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

    match &server_info.role {
        Role::Master => Ok(()),
        Role::Replica {
            master_host,
            master_port,
            ..
        } => {
            let master_port = *master_port;
            let addr = format!("{}:{}", master_host, master_port).parse()?;
            debug!("Replica-Master handshake addr:{}", addr);

            let socket = TcpSocket::new_v4()?;
            let mut stream = socket.connect(addr).await?;
            let mut read_buf: Vec<u8> = Vec::new();
            let mut write_buf: Vec<u8> = Vec::with_capacity(1024);
            let mut read_offset = 0; //i think offset will go here

            handshake(ctx, server_info, &mut stream, &mut read_buf, &mut write_buf).await?;

            //listening for messages from master here - INTERNAL_CONNECTION
            let mut replies: Vec<Value> = Vec::new();
            loop {
                loop {
                    let (consumed, _) = handle_request(ctx, &read_buf, &mut replies);
                    if consumed == 0 {
                        break;
                    }
                    ctx.repl_offset.fetch_add(consumed, Ordering::SeqCst);
                    debug!(
                        "request from master on handle_replica_master_connection: {:?}",
                        std::str::from_utf8(&read_buf)
                    );
                    read_buf.drain(..consumed);
                }
                send(&mut stream, &mut write_buf, &replies, true).await?;
                replies.clear();

                if stream.read_buf(&mut read_buf).await? == 0 {
                    return Ok(()); // master closed the connection
                }
            }
        }
    }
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
    send(&mut stream, &mut write_buf, &request, false).await?;

    //wait for response-1
    let _reply = read_reply(ctx, &mut stream, &mut read_buf).await?; // PONG

    // handshake-2a
    let request = [Value::Arrays(Vec::from([
        Value::BulkString(Vec::from("REPLCONF")),
        Value::BulkString(Vec::from("listening-port")),
        Value::BulkString(Vec::from(server_info.port.to_string())),
    ]))];
    send(&mut stream, &mut write_buf, &request, false).await?;

    //wait for response-2a
    let _reply = read_reply(ctx, &mut stream, &mut read_buf).await?; // OK

    // handshake-2b
    let request = [Value::Arrays(Vec::from([
        Value::BulkString(Vec::from("REPLCONF")),
        Value::BulkString(Vec::from("capa")),
        Value::BulkString(Vec::from("psync2")),
    ]))];
    send(&mut stream, &mut write_buf, &request, false).await?;

    //wait for response-2b
    let _reply = read_reply(ctx, &mut stream, &mut read_buf).await?; // OK

    // handshake-3
    let request = [Value::Arrays(Vec::from([
        Value::BulkString(Vec::from("PSYNC")),
        Value::BulkString(Vec::from("?")),
        Value::BulkString(Vec::from("-1")),
    ]))];
    send(&mut stream, &mut write_buf, &request, false).await?;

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
