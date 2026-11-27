use crate::constants;
use crate::db::Entry;
use crate::resp::Value;
use crate::server::{Context, Role};
use base64::prelude::BASE64_STANDARD;
use base64::prelude::*;
use std::ascii::AsciiExt;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tracing::{debug, error};

#[derive(Debug)]
pub enum Command {
    Ping,
    Echo(Vec<u8>),
    Unsupported,
    Set(Vec<Value>),
    Get(Vec<Value>),
    Info(InfoCommand),
    ReplConf(ReplConfCommand),
    Psync(Vec<u8>, i32),
}

#[derive(Debug)]
pub enum ReplConfCommand {
    GetAck(Vec<u8>),
    Monitoring(Vec<u8>),
    Capa(Vec<u8>),
    Unsupported,
}

#[derive(Debug)]
pub enum InfoCommand {
    Replication,
    UnsupportedInfoArg,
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
                    replication_id.to_vec(),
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
                    _ => Command::Unsupported,
                }
            }
            (b"ECHO", [Value::BulkString(response)]) => Command::Echo(response.to_vec()),
            (b"SET", [args @ ..]) => Command::Set(args.to_vec()),
            (b"GET", [args @ ..]) => Command::Get(args.to_vec()),
            _ => Command::Unsupported,
        }
    }

    pub fn should_forward(&self) -> bool {
        match self {
            Command::Set(_) => true,
            _ => false,
        }
    }
}
pub fn handle_ping(ctx: &Context, replies: &mut Vec<Value>) {
    if (!ctx.is_replica()) {
        replies.push(Value::SimpleString(Vec::from("PONG")));
    }
}

pub fn handle_echo(replies: &mut Vec<Value>, response: Vec<u8>) {
    replies.push(Value::BulkString(response))
}

pub fn handle_set(ctx: &Context, replies: &mut Vec<Value>, args: Vec<Value>) {
    //revisit the way we handle this. We seem to clone quite a bit
    match args.as_slice() {
        [Value::BulkString(key), Value::BulkString(value)] => {
            if let Err(e) = ctx.db_handle.set(key.to_vec(), Entry::new(value.clone())) {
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
    if (!ctx.is_replica()) {
        replies.push(Value::SimpleString(Vec::from("OK")));
    }
}

pub fn handle_get(ctx: &Context, replies: &mut Vec<Value>, args: Vec<Value>) {
    match args.as_slice() {
        [Value::BulkString(key)] => match ctx.db_handle.get(&key) {
            Ok(Some(value)) => replies.push(Value::BulkString(value.get().into())),
            Ok(None) => replies.push(Value::NullBulkString),
            Err(e) => {
                error!("Error doing GET: {:?}", e);
                replies.push(Value::SimpleString(Vec::from("error")));
            }
        },
        _ => {
            error!("GET did not receive enough args: {:?}", args);
            replies.push(Value::SimpleString(Vec::from("error")));
        }
    }
}

pub fn handle_info(ctx: &Context, replies: &mut Vec<Value>, arg_type: InfoCommand) {
    match arg_type {
        InfoCommand::Replication => {
            let server_info = &ctx.server_info;
            replies.push(server_info.encode());
        }
        _ => replies.push(Value::SimpleString(Vec::from("error"))),
    }
}

pub fn handle_replconf(ctx: &Context, cmd: &ReplConfCommand, replies: &mut Vec<Value>) {
    if (ctx.is_replica()) {
        let offset = ctx.repl_offset.load(Ordering::SeqCst);
        match cmd {
            ReplConfCommand::GetAck(_arg) => {
                replies.push(Value::Arrays(Vec::from([
                    Value::BulkString(Vec::from("REPLCONF")),
                    Value::BulkString(Vec::from("ACK")),
                    Value::BulkString(offset.to_string().into_bytes()),
                ])));
            }
            _ => replies.push(Value::SimpleString(Vec::from("OK"))),
        }
    } else {
        debug!("REPLCONF handled by the master");
        replies.push(Value::SimpleString(Vec::from("OK")));
    }
}

pub fn handle_unsupported(replies: &mut Vec<Value>) {
    replies.push(Value::SimpleString(Vec::from("error")))
}

pub fn handle_psync(ctx: &Context, replies: &mut Vec<Value>) {
    replies.push(Value::SimpleString(Vec::from(format!(
        "FULLRESYNC {} 0",
        ctx.server_info.master_replid
    ))));

    //if master we add it our in-memory replica list
    //add to replica list in ctx
    // let (tx, _rx) = tokio::sync::mpsc::unbounded_channel::<Value>();
    // ctx.add_replica(tx);

    // Reply with a RDB file
    let rdb_file_bytes = BASE64_STANDARD.decode(constants::EMPTY_RDB_FILE).unwrap();
    replies.push(Value::RdbFile(rdb_file_bytes));
}
