use crate::command::ConfigCommand::Unsupported;
use crate::constants;
use crate::db::{Entry, Ttl, TtlUnit};
use crate::rdb::{Rdb, save_rdb_file};
use crate::resp::Value;
use crate::resp::Value::RdbFile;
use crate::server::{Context, Role};
use base64::prelude::BASE64_STANDARD;
use base64::prelude::*;
use bytes::Bytes;
use std::ascii::AsciiExt;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tokio::task::JoinHandle;
use tracing::{debug, error};

#[derive(Debug)]
pub enum Command {
    Ping,
    Echo(Bytes),
    Unsupported,
    Set(Vec<Value>),
    Get(Vec<Value>),
    Info(InfoCommand),
    ReplConf(ReplConfCommand),
    Psync(Bytes, i32),
    Config(ConfigCommand),
    Keys(Bytes),
    Wait {
        num_replicas: usize,
        timeout: Duration,
    },
    Save,
}

#[derive(Debug)]
pub enum ReplConfCommand {
    GetAck(Bytes),
    Monitoring(Bytes),
    Capa(Bytes),
    Unsupported,
    Ack(usize),
}

#[derive(Debug)]
pub enum InfoCommand {
    Replication,
    UnsupportedInfoArg,
}

#[derive(Debug)]
pub enum ConfigCommand {
    Get(ConfigGetArgs),
    Unsupported,
}

#[derive(Debug)]
pub enum ConfigGetArgs {
    Dir,
    DbFileName,
    AppendOnly,
    AppendDirName,
    AppendFileName,
    AppendFsync,
}

impl InfoCommand {}

impl Command {
    pub fn try_from(value: &Value) -> Command {
        let Value::Arrays(items) = value else {
            return Command::Unsupported;
        };
        let [Value::BulkString(command), args @ ..] = items.as_slice() else {
            return Command::Unsupported;
        };

        match (command.to_ascii_uppercase().as_slice(), args) {
            (b"PING", []) => Command::Ping,
            (b"INFO", [Value::BulkString(arg)]) => match arg.to_ascii_uppercase().as_slice() {
                b"REPLICATION" => Command::Info(InfoCommand::Replication),
                _ => Command::Info(InfoCommand::UnsupportedInfoArg),
            },
            (b"PSYNC", [Value::BulkString(replication_id), Value::BulkString(offset)]) => {
                Command::Psync(
                    replication_id.clone(),
                    std::str::from_utf8(offset).unwrap().parse().unwrap(),
                )
            }
            (b"REPLCONF", [Value::BulkString(cmd), Value::BulkString(arg)]) => {
                match cmd.to_ascii_uppercase().as_slice() {
                    b"LISTENING-PORT" => {
                        Command::ReplConf(ReplConfCommand::Monitoring(arg.clone()))
                    }
                    b"CAPA" => Command::ReplConf(ReplConfCommand::Capa(arg.clone())),
                    b"GETACK" => Command::ReplConf(ReplConfCommand::GetAck(arg.clone())),
                    b"ACK" => {
                        let offset: usize = std::str::from_utf8(arg).unwrap().parse().unwrap(); //todo: all these str to usize conversions are panicky
                        Command::ReplConf(ReplConfCommand::Ack(offset))
                    }
                    _ => Command::Unsupported,
                }
            }
            (b"WAIT", [Value::BulkString(num_replicas), Value::BulkString(timeout)]) => {
                Command::Wait {
                    num_replicas: std::str::from_utf8(num_replicas).unwrap().parse().unwrap(),
                    timeout: Duration::from_millis(
                        std::str::from_utf8(timeout).unwrap().parse().unwrap(),
                    ),
                }
            }
            (b"CONFIG", [Value::BulkString(config_command), Value::BulkString(arg)]) => {
                match config_command.to_ascii_uppercase().as_slice() {
                    b"GET" => match arg.to_ascii_uppercase().as_slice() {
                        b"DIR" => Command::Config(ConfigCommand::Get(ConfigGetArgs::Dir)),
                        b"DBFILENAME" => {
                            Command::Config(ConfigCommand::Get(ConfigGetArgs::DbFileName))
                        }
                        b"APPENDONLY" => {
                            Command::Config(ConfigCommand::Get(ConfigGetArgs::AppendOnly))
                        }
                        b"APPENDDIRNAME" => {
                            Command::Config(ConfigCommand::Get(ConfigGetArgs::AppendDirName))
                        }
                        b"APPENDFILENAME" => {
                            Command::Config(ConfigCommand::Get(ConfigGetArgs::AppendFileName))
                        }
                        b"APPENDFSYNC" => {
                            Command::Config(ConfigCommand::Get(ConfigGetArgs::AppendFsync))
                        }
                        _ => Command::Config(Unsupported),
                    },
                    _ => Command::Config(Unsupported),
                }
            }
            (b"SAVE", _) => Command::Save,
            (b"KEYS", [Value::BulkString(search_str)]) => Command::Keys(search_str.clone()),
            (b"ECHO", [Value::BulkString(response)]) => Command::Echo(response.clone()),
            (b"SET", [args @ ..]) => Command::Set(args.to_vec()),
            (b"GET", [args @ ..]) => Command::Get(args.to_vec()),
            _ => Command::Unsupported,
        }
    }

    pub fn is_write(&self) -> bool {
        match self {
            Command::Set(_) => true,
            _ => false,
        }
    }
}
pub fn handle_ping(ctx: &Context, replies: &mut Vec<Value>) {
    if (!ctx.is_replica()) {
        replies.push(Value::simple_string("PONG"));
    }
}

pub fn handle_echo(replies: &mut Vec<Value>, response: Bytes) {
    replies.push(Value::bulk_string(response))
}

pub fn handle_set(ctx: &Context, replies: &mut Vec<Value>, args: Vec<Value>) {
    //revisit the way we handle this. We seem to clone quite a bit
    match args.as_slice() {
        [Value::BulkString(key), Value::BulkString(value)] => {
            if let Err(e) = ctx
                .db_handle
                .set(key.to_vec(), Entry::new(key.clone(), value.clone()))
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
            let expiry_duration: u64 = String::from_utf8(expiry_duration.to_vec())
                .unwrap()
                .parse()
                .unwrap_or(0); //we should probably throw this

            let ttl: Option<Ttl> = match expiry_unit.to_ascii_uppercase().as_slice() {
                b"EX" => Some(Ttl::new(Duration::from_secs(expiry_duration), TtlUnit::SEC)),
                b"PX" => Some(Ttl::new(
                    Duration::from_millis(expiry_duration),
                    TtlUnit::MILLIS,
                )),
                _ => None,
            };
            if let Err(e) = ctx.db_handle.set(
                key.to_vec(),
                Entry::with_ttl(key.clone(), value.clone(), ttl),
            ) {
                error!("Error doing SET: {:?}", e);
            }
        }
        _ => {
            error!("SET did not receive enough args: {:?}", args);
        }
    }
    if (!ctx.is_replica()) {
        replies.push(Value::simple_string("OK"));
    }
}

pub fn handle_get(ctx: &Context, replies: &mut Vec<Value>, args: Vec<Value>) {
    match args.as_slice() {
        [Value::BulkString(key)] => match ctx.db_handle.get(key.clone()) {
            Ok(Some(value)) => replies.push(Value::BulkString(value.get().into())),
            Ok(None) => replies.push(Value::NullBulkString),
            Err(e) => {
                error!("Error doing GET: {:?}", e);
                replies.push(Value::simple_string("error"));
            }
        },
        _ => {
            error!("GET did not receive enough args: {:?}", args);
            replies.push(Value::simple_string("error"));
        }
    }
}

pub fn handle_info(ctx: &Context, replies: &mut Vec<Value>, arg_type: InfoCommand) {
    match arg_type {
        InfoCommand::Replication => {
            let server_info = &ctx.server_info;
            replies.push(server_info.encode());
        }
        _ => replies.push(Value::simple_string("error")),
    }
}

pub fn handle_replconf(ctx: &Context, cmd: &ReplConfCommand, replies: &mut Vec<Value>) {
    if (ctx.is_replica()) {
        let offset = ctx.repl_offset.load(Ordering::SeqCst); //this is
        match cmd {
            ReplConfCommand::GetAck(_arg) => {
                replies.push(Value::array([
                    Bytes::from("REPLCONF"),
                    "ACK".into(),
                    Bytes::from(offset.to_string()),
                ]));
            }
            _ => replies.push(Value::simple_string("OK")),
        }
    } else {
        //right so here the master could see that the message is a ACK and notify the WAIT task
        match cmd {
            ReplConfCommand::Ack(offset) => {
                let master_write_offset = ctx.master_write_offset.load(Ordering::SeqCst);
                debug!(
                    "REPLCONF ACK handled by the master. Replica offset: {} master offset {}",
                    offset, master_write_offset
                );
                if *offset >= master_write_offset {
                    ctx.wait_acks.fetch_add(1, Ordering::SeqCst);
                    debug!("Incremented wait acks here: {}", ctx.count_acked());
                    ctx.wait_notifier.notify_waiters();
                }
            }
            _ => {}
        }
        replies.push(Value::simple_string("OK"));
    }
}

pub fn handle_config(ctx: &Context, replies: &mut Vec<Value>, cmd: ConfigCommand) {
    match cmd {
        ConfigCommand::Get(arg) => match arg {
            ConfigGetArgs::Dir => {
                let dir = ctx.args.dir.clone();
                replies.push(Value::array([
                    Bytes::from("dir"),
                    Bytes::from(dir.to_string_lossy().into_owned()),
                ]));
            }
            ConfigGetArgs::DbFileName => {
                let db_file_name = ctx.args.dbfilename.clone();
                replies.push(Value::array([
                    Bytes::from("dbfilename"),
                    Bytes::from(db_file_name),
                ]))
            }
            ConfigGetArgs::AppendOnly => {
                let append_only_option = ctx.args.appendonly.clone();
                replies.push(Value::array([
                    Bytes::from("appendonly"),
                    Bytes::from(append_only_option),
                ]))
            }
            ConfigGetArgs::AppendDirName => {
                let append_only_dir = ctx.args.appenddirname.clone();
                replies.push(Value::array([
                    Bytes::from("appenddirname"),
                    Bytes::from(append_only_dir.to_string_lossy().into_owned()),
                ]))
            }
            ConfigGetArgs::AppendFileName => {
                let append_file_name = ctx.args.appendfilename.clone();
                replies.push(Value::array([
                    Bytes::from("appendfilename"),
                    Bytes::from(append_file_name),
                ]))
            }
            ConfigGetArgs::AppendFsync => {
                let append_fsync = ctx.args.appendfsync.clone();
                replies.push(Value::array([
                    Bytes::from("appendfsync"),
                    Bytes::from(append_fsync),
                ]))
            }
        },
        ConfigCommand::Unsupported => {}
    }
}

pub fn handle_save(ctx: &Context, replies: &mut Vec<Value>) {
    //TODO: implement snapshotting
    let db_snapshot = ctx.db_handle.snapshot();
    let args = &ctx.args;

    if let Err(_e) = save_rdb_file(args.clone(), db_snapshot) {
        //todo -> moving the snapshot into save_rdb_file
    };
    replies.push(Value::simple_string("OK"))
}

pub fn handle_unsupported(replies: &mut Vec<Value>) {
    replies.push(Value::simple_string("error"))
}

pub fn handle_psync(ctx: &Context, replies: &mut Vec<Value>) {
    replies.push(Value::simple_string(format!(
        "FULLRESYNC {} 0",
        ctx.server_info.master_replid
    )));

    //if master we add it our in-memory replica list
    //add to replica list in ctx
    // let (tx, _rx) = tokio::sync::mpsc::unbounded_channel::<Value>();
    // ctx.add_replica(tx);

    // Reply with a RDB file
    let rdb_file_bytes = BASE64_STANDARD.decode(constants::EMPTY_RDB_FILE).unwrap();
    replies.push(Value::rdb_string(rdb_file_bytes));
}

pub async fn handle_wait(ctx: &Context, num_replicas: usize) -> i64 {
    //we should probably return the join handle for this
    let request = Value::array(["REPLCONF", "GETACK", "*"]);
    ctx.propagate(request);
    wait_for_replicas(ctx, num_replicas).await
}

async fn wait_for_replicas(ctx: &Context, num_replicas: usize) -> i64 {
    let connected_replicas = ctx.replicas.lock().unwrap().len();

    if (ctx.master_write_offset.load(Ordering::SeqCst) == 0) {
        return connected_replicas as i64;
    }

    if (connected_replicas == 0 || connected_replicas < num_replicas) {
        return connected_replicas as i64;
    }

    loop {
        ctx.wait_notifier.notified().await;
        debug!("Notifications recieved: {}", ctx.count_acked());

        if ctx.count_acked() >= (num_replicas as i64) {
            return ctx.count_acked();
        }
    }
}
