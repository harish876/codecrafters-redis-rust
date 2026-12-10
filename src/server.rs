use crate::command::{Command, ConfigCommand, ConfigGetArgs};
use crate::constants;
use crate::db::{Db, Entry};
use crate::resp::Value;
use crate::{command, rdb};
use crate::{resp, server};
use std::any::Any;
use std::env::{args, current_dir};
use std::io::Write;

use crate::resp::Value::RdbFile;
use bytes::{Buf, Bytes, BytesMut};
use clap::Parser;
use clap::builder::Str;
use std::io;
use std::io::Error;
use std::path::PathBuf;
use std::sync::atomic::Ordering::SeqCst;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::mpsc::error::SendError;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio::sync::{Notify, mpsc};
use tokio::time::{sleep, timeout as tokio_timeout};
use tracing::{debug, error, info};
use tracing_subscriber::EnvFilter;

#[derive(Clone)]
pub struct Context {
    pub args: Arc<Args>,
    pub db_handle: Db,
    pub server_info: ServerInfo,
    pub replicas: Arc<Mutex<Vec<UnboundedSender<Value>>>>,

    pub repl_offset: Arc<AtomicUsize>, //only used by replica to track write + read commands
    pub master_write_offset: Arc<AtomicUsize>, //only used by replica

    pub wait_notifier: Arc<Notify>,
    pub wait_acks: Arc<AtomicUsize>, //only used by replica

    pub aof_producer: Option<Arc<Mutex<UnboundedSender<Value>>>>,
}

// pub struct AofOptions {
//     pub enabled: bool,
//     pub incr: AtomicUsize,
//     pub fsync_strategy: AofFsyncStrategy,
// }
//
// pub enum AofFsyncStrategy {
//     EverySec,
//     Always,
//     Unsupported,
// }
//
// impl From<&str> for AofFsyncStrategy {
//     fn from(value: &str) -> Self {
//         match value {
//             "everysec" => EverySec,
//             "always" => Always,
//             _ => Unsupported,
//         }
//     }
// }
// impl AofOptions {
//     pub fn new() -> Self {
//         Self {
//             enabled: false,
//             incr: AtomicUsize::new(1),
//             fsync_strategy: EverySec,
//         }
//     }
//
//     pub fn with_args(args: &Args) -> Self {
//         Self {
//             enabled: args.appendonly == "yes",
//             incr: AtomicUsize::new(1),
//             fsync_strategy: AofFsyncStrategy::from(args.appendfsync.as_str()),
//         }
//     }
// }

impl Context {
    pub fn new() -> Context {
        Context {
            db_handle: Db::new(),
            args: Arc::new(Args::new().unwrap()), //fix this error ig
            server_info: ServerInfo::new(),
            replicas: Arc::new(Mutex::new(Vec::new())),

            repl_offset: Arc::new(AtomicUsize::new(0)),
            master_write_offset: Arc::new(AtomicUsize::new(0)),

            wait_notifier: Arc::new(Notify::new()),
            wait_acks: Arc::new(AtomicUsize::new(0)),

            aof_producer: None,
        }
    }

    pub fn with_args(args: &Args) -> Context {
        Context {
            db_handle: Db::new(),
            args: Arc::new(args.clone()), //can we remove this copy? -< made it into an arc
            server_info: ServerInfo::with_args(args),
            replicas: Arc::new(Mutex::new(Vec::new())),

            repl_offset: Arc::new(AtomicUsize::new(0)),
            master_write_offset: Arc::new(AtomicUsize::new(0)),

            wait_notifier: Arc::new(Notify::new()),
            wait_acks: Arc::new(AtomicUsize::new(0)),

            aof_producer: None,
        }
    }

    pub fn attach_aof_producer(&mut self, sender: UnboundedSender<Value>) {
        self.aof_producer = Some(Arc::new(Mutex::new(sender))); //sender moved into context right
    }

    pub fn propagate_to_aof_channel(&self, value: Value) -> Result<(), SendError<Value>> {
        if self.aof_producer.is_none() {
            return Ok(());
        }

        //do we need a mutable aof_producer?
        self.aof_producer
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .send(value)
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
        self.replicas
            .lock()
            .unwrap()
            .retain(|tx| tx.send(value.clone()).is_ok());
    }

    pub fn is_replica(&self) -> bool {
        matches!(self.server_info.role, Role::Replica { .. })
    }

    pub fn is_master(&self) -> bool {
        matches!(self.server_info.role, Role::Master)
    }

    pub fn count_acked(&self) -> i64 {
        return self.wait_acks.load(Ordering::SeqCst) as i64;
    }

    pub fn reset_wait_acks(&self) {
        return self.wait_acks.store(0, Ordering::SeqCst);
    }
}

#[derive(Parser, Debug, Clone)]
#[command(version, about)]
pub struct Args {
    #[arg(short, long, default_value_t = 6379)]
    pub port: u16,

    #[arg(long, default_value = "master")]
    pub replicaof: String,

    #[arg(short, long)]
    pub verbose: bool,

    #[arg(long, default_value = "default")]
    pub dir: PathBuf,

    #[arg(long, default_value = "dump.rdb")]
    pub dbfilename: String,

    #[arg(long, default_value = "no")]
    pub appendonly: String, //Controls whether AOF persistence is enabled or disabled

    #[arg(long, default_value = "appendonlydir")]
    pub appenddirname: PathBuf, //The subdirectory under dir where AOF and manifest files are stored

    #[arg(long, default_value = "appendonly.aof")]
    pub appendfilename: String, //Controls whether AOF persistence is enabled or disabled

    #[arg(long, default_value = "everysec")]
    pub appendfsync: String, //Controls whether AOF persistence is enabled or disabled
}
impl Args {
    pub fn new() -> io::Result<Self> {
        let args = &mut Self::parse();

        //this means no --dir flag was passed in
        // i hate this code
        if args.dir.to_owned().to_string_lossy() == "default" {
            args.dir = current_dir()?;
        }

        Ok(args.clone())
    }

    pub fn is_aof_enabled(&self) -> bool {
        return self.appendonly == "yes";
    }
}

fn create_append_only_artifacts(args: &Args) -> Result<(), Error> {
    //lets create dir/appendonlydir. making it an enum would be nicer
    if args.appendonly == "no" {
        return Ok(());
    }

    let append_dir = args.dir.join(args.appenddirname.clone());
    debug!("creating appenddir {:?}", append_dir);

    if !std::fs::exists(&append_dir)? {
        std::fs::create_dir_all(&append_dir)?;
    }

    //lets create the aof file now
    let increment_num = 1; //todo: make it part of ctx idk
    let append_file_name = format!("{}.{}.incr.aof", args.appendfilename, increment_num);
    std::fs::File::create_new(append_dir.join(&append_file_name))?;

    //lets create the manifest file now
    let manifest_file_name = format!("{}.manifest", args.appendfilename);
    let manifest_file_path = append_dir.join(manifest_file_name);
    std::fs::File::create_new(&manifest_file_path)?;

    let manifest_file_contents = format!("file {} seq 1 type i", &append_file_name); //TODO: figure out writer
    let mut f = std::fs::File::options()
        .append(true)
        .open(&manifest_file_path)?;
    writeln!(&mut f, "{}", manifest_file_contents)?;
    Ok(())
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
        Value::bulk_string(response)
    }
}

impl Role {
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
                Command::Config(cmd) => command::handle_config(ctx, replies, cmd),
                Command::Save => command::handle_save(ctx, replies),
                Command::Keys(search_str) => match search_str.as_ref() {
                    // The RDB file was loaded into the Db at startup, so KEYS reads the Db:
                    // no file access here, and keys SET since startup are included.
                    b"*" => replies.push(Value::array(ctx.db_handle.keys())),
                    _ => replies.push(Value::simple_string("error")), // only "*" is supported
                },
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
                //avoid this clone somehow
                //propagate to the aof channel
                ctx.propagate_to_aof_channel(value.clone()).unwrap();

                //propagate to the replica channel
                if ctx.is_master() {
                    debug!("Consumed bytes at propagate: {}", consumed);
                    ctx.master_write_offset
                        .fetch_add(consumed, Ordering::SeqCst);
                    ctx.propagate(value);
                }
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
/// Read `--dir`/`--dbfilename` and put every live key from it into the Db.
/// A missing file (or no --dir/--dbfilename) means an empty database, not an error.
/// Runs once at startup, so blocking file I/O here doesn't stall any connection.
fn load_rdb_into_db(ctx: &Context) {
    let file = match rdb::RdbFile::from_args(ctx.args.clone()) {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            info!("No RDB file found: starting with an empty database");
            return;
        }
        Err(e) => {
            error!("Failed to read RDB file: {e}");
            return;
        }
    };

    let rdb = match file.decode() {
        Ok(rdb) => rdb,
        Err(e) => {
            error!("Failed to decode RDB file: {e:?}");
            return;
        }
    };

    let mut loaded = 0;
    for subsection in rdb.data.subsections {
        if subsection.db_number != 0 {
            continue; // only database 0 is supported
        }
        for entry in subsection.entries {
            if entry.is_expired() {
                continue; // already expired: don't load it
            }
            let key = entry.key.clone();
            if let Err(e) = ctx.db_handle.set(key, entry) {
                error!("Failed to load RDB entry: {e:?}");
            } else {
                loaded += 1;
            }
        }
    }
    info!("Loaded {loaded} keys from RDB file");
}

pub async fn init_server() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("debug")),
        )
        .init();

    let args = Arc::new(Args::new()?);
    let mut ctx = Context::with_args(args.as_ref());

    //TODO: nice helpers here to factor out this code
    if (args.is_aof_enabled()) {
        let (sender, mut receiver) = mpsc::unbounded_channel::<resp::Value>();

        ctx.attach_aof_producer(sender);

        //lets create the aof artifacts
        create_append_only_artifacts(&args)?;

        tokio::spawn(async move {
            let append_dir = args.dir.join(args.appenddirname.clone());
            let append_file_name = format!("{}.{}.incr.aof", args.appendfilename, 1);

            let mut aof_file = std::fs::File::options()
                .append(true)
                .open(append_dir.join(&append_file_name))
                .unwrap(); //todo handle this unwrap

            //we could just open the file in append only mode
            while let Some(value) = receiver.recv().await {
                debug!("Value recieved in AOF channel: {:?}", value);
                value.encode(&mut aof_file).unwrap(); //todo handle this unwrap
            }
        });
    }

    let ctx = Arc::new(ctx); //reinit pattern of doom

    // Load the RDB snapshot once, before serving anyone.
    load_rdb_into_db(&ctx);

    let addr = format!("127.0.0.1:{}", ctx.args.port);
    let listener = TcpListener::bind(addr).await?;
    info!("Listening on port {}\n", ctx.args.port);

    match ctx.server_info.role {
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

/*
        Client  ----------------------> Server
                     Connection
                        |
                        |
                        |
                       Task

       [Task-1 Client <-> Master]  (Master can accept connections)
            (Master main listening task) (these are per connection so Task1...n) (lives as long as the connection is open)

       [Task-2 Client <-> Replica] (Replica can accept connections)
            (Replica main listening task)

       [Task-3 Replica <-> Master] (Replica establishes connection with master but master wants to send stuff)
            This is a task in replica process


*/
pub async fn serve_connection(ctx: &Context, conn: &mut TcpStream) -> io::Result<()> {
    match serve_as_client(ctx, conn).await? {
        ClientEnd::Disconnected => Ok(()),
        ClientEnd::BecameReplica(rx) => serve_as_replica(ctx, conn, rx).await,
    }
}

async fn serve_as_client(ctx: &Context, conn: &mut TcpStream) -> io::Result<ClientEnd> {
    let mut read_buf = BytesMut::new();
    let mut write_buf: Vec<u8> = Vec::with_capacity(1024);
    let mut replies: Vec<Value> = Vec::new();

    read_and_handle_request_master(ctx, conn, &mut read_buf, &mut write_buf, &mut replies).await
}

async fn read_and_handle_request_master(
    ctx: &Context,
    conn: &mut TcpStream,
    mut read_buf: &mut BytesMut,
    mut write_buf: &mut Vec<u8>,
    mut replies: &mut Vec<Value>,
) -> io::Result<ClientEnd> {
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
            read_buf.advance(consumed);
            if !matches!(action, HandleRequestAction::None) {
                request_action = action;
            }
        }

        // 2. Act on it, before sending.
        let replica_rx = match request_action {
            HandleRequestAction::None => None,
            HandleRequestAction::IsReplicaMasterConnected => {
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
                            let value =
                                error!("HandleRequestAction::Wait timed out after {:?}", timeout);
                            ctx.count_acked()
                        }
                    };
                replies.push(Value::Integer(value as i64));
                ctx.reset_wait_acks();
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
    ctx: &Context,
    conn: &mut TcpStream,
    mut rx: UnboundedReceiver<Value>,
) -> io::Result<()> {
    //we should write/forward and read from the stream too
    let mut read_buf = BytesMut::new();
    let mut write_buf: Vec<u8> = Vec::with_capacity(1024);
    let (mut reader, mut writer) = conn.split();

    loop {
        tokio::select! {
            //write messages to replica
            msg = rx.recv() => match msg {
                Some(val) => {
                    val.encode(&mut write_buf)?;
                    writer.write_all(&write_buf).await?;
                    write_buf.clear();
                },
                None => return Ok(())
            },
            //read loop -> read messages from replica
            n = reader.read_buf(&mut read_buf) => {
                if n? == 0 {
                    break;
                }
                debug!(
                    "response from replica to master: {:?}",
                    std::str::from_utf8(&*read_buf),
                 );
                let mut replies = Vec::new(); //replies is never used right

                loop {
                    let (consumed, _action) = handle_request(ctx, &read_buf, &mut replies);
                    if consumed == 0 {
                        break; // nothing complete left: wait for more bytes
                    }
                    read_buf.advance(consumed);
                }
                replies.clear();
            }
        }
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
            let mut read_buf: BytesMut = BytesMut::new();
            let mut write_buf: Vec<u8> = Vec::with_capacity(1024);
            let mut replies: Vec<Value> = Vec::new();

            handshake(ctx, server_info, &mut stream, &mut read_buf, &mut write_buf).await?;

            //listening for messages from master here - INTERNAL_CONNECTION
            read_and_handle_request_replica(
                ctx,
                &mut stream,
                &mut read_buf,
                &mut write_buf,
                &mut replies,
            )
            .await
        }
    }
}

async fn read_and_handle_request_replica(
    ctx: &Context,
    mut stream: &mut TcpStream,
    mut read_buf: &mut BytesMut,
    mut write_buf: &mut Vec<u8>,
    mut replies: &mut Vec<Value>,
) -> Result<(), Box<dyn std::error::Error>> {
    loop {
        loop {
            let (consumed, _) = handle_request(ctx, &read_buf, &mut replies);
            if consumed == 0 {
                break;
            }
            ctx.repl_offset.fetch_add(consumed, Ordering::SeqCst); //count bytes consumed by the replica
            debug!(
                "request from master on handle_replica_master_connection: {:?}",
                std::str::from_utf8(&read_buf)
            );
            read_buf.advance(consumed);
        }
        send(&mut stream, &mut write_buf, &replies, true).await?;
        replies.clear();

        if stream.read_buf(&mut read_buf).await? == 0 {
            return Ok(()); // master closed the connection
        }
    }
}

async fn handshake(
    ctx: &Context,
    server_info: &ServerInfo,
    mut stream: &mut TcpStream,
    mut read_buf: &mut BytesMut,
    mut write_buf: &mut Vec<u8>,
) -> Result<(), Box<dyn std::error::Error>> {
    // handshake-1
    let request = [Value::array(["PING"])];
    send(&mut stream, &mut write_buf, &request, false).await?;

    //wait for response-1
    let _reply = read_reply(ctx, &mut stream, &mut read_buf).await?; // PONG

    // handshake-2a
    let port = server_info.port.to_string();
    let request = [Value::array([
        Bytes::from("REPLCONF"),
        "listening-port".into(),
        port.into(),
    ])];
    send(&mut stream, &mut write_buf, &request, false).await?;

    //wait for response-2a
    let _reply = read_reply(ctx, &mut stream, &mut read_buf).await?; // OK

    // handshake-2b
    let request = [Value::array(["REPLCONF", "capa", "psync2"])];
    send(&mut stream, &mut write_buf, &request, false).await?;

    //wait for response-2b
    let _reply = read_reply(ctx, &mut stream, &mut read_buf).await?; // OK

    // handshake-3
    let request = [Value::array(["PSYNC", "?", "-1"])];
    send(&mut stream, &mut write_buf, &request, false).await?;

    //wait for response-3
    let _reply = read_reply(ctx, &mut stream, &mut read_buf).await?;
    let _reply = read_rdb(ctx, &mut stream, &mut read_buf).await?;
    Ok(())
}

async fn read_reply(
    _ctx: &Context,
    stream: &mut TcpStream,
    read_buf: &mut BytesMut,
) -> io::Result<Value> {
    loop {
        debug!(
            "response from master on handshake read_reply: {:?}",
            std::str::from_utf8(read_buf),
        );

        match Value::decode(&read_buf) {
            Ok(Some((request, consumed))) => {
                read_buf.advance(consumed);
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
    read_buf: &mut BytesMut,
) -> io::Result<Value> {
    loop {
        debug!(
            "response length from master on handshake read_reply: {}",
            read_buf.len(),
        );
        //read the rdb string after the $ prefix, similar to pos+1
        match Value::decode_rdb_string(&read_buf) {
            Ok(Some((request, consumed))) => {
                read_buf.advance(consumed);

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
        assert_eq!(*replies.get(0).unwrap(), Value::simple_string("PONG"));
        assert_eq!(consumed, 14);
        pos += consumed;

        let (consumed, _) = handle_request(&ctx, &input[pos..], &mut replies);
        assert_eq!(*replies.get(0).unwrap(), Value::simple_string("PONG"));
        pos += consumed;

        assert_eq!(
            pos,
            input.len(),
            "both commands should consume the whole input"
        );
    }
}
