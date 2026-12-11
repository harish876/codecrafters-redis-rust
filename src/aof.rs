use crate::aof::AofDataFielType::{Incr, Unsupported};
use crate::command::{Command, handle_get, handle_set};
use crate::resp::{DecodeError, Value};
use crate::server::{AofFsyncStrategy, Args, Context};
use crate::{command, resp};
use bytes::{Buf, BytesMut};
use std::io;
use std::io::{BufRead, BufReader, Error};
use std::io::{Read, Write};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tracing::{debug, error};

pub fn replay_aof_file(ctx: &Context) -> Result<(), DecodeError> {
    let args = &ctx.args;
    let manifest_file_result = std::fs::File::options()
        .read(true)
        .open(args.get_aof_manifest_file());

    match manifest_file_result {
        Ok(manifest_file) => {
            //format file <random_file_name>.1.incr.aof seq 1 type i
            let mut reader = BufReader::new(manifest_file);
            let data_file_entries: Vec<AofManifestEntry> = reader
                .lines()
                .filter_map(|line| line.ok())
                .filter_map(|entry| parse_aof_manifest_entry(entry).ok())
                .collect();

            debug!("data file entries {:?}", data_file_entries);

            for data_file in data_file_entries {
                let data_file_result = std::fs::File::options()
                    .read(true)
                    .open(args.get_aof_dir().join(&data_file.data_file_name));

                if data_file_result.is_err() {
                    //Handle err
                    error!("error opening data_file_entry {:?}", data_file);
                }

                let data_file = data_file_result.unwrap();
                let values = replay_from_reader(data_file)?;
                for value in values {
                    let cmd = Command::try_from(&value);

                    match cmd {
                        Command::Set(args) => handle_set(&ctx, &mut vec![], args),
                        Command::Get(args) => handle_get(ctx, &mut vec![], args),
                        _ => {}
                    }
                }
            }
            Ok(())
        }
        Err(e) => {
            error!("error reading manifest file");
            return Err(DecodeError::NotImplemented); //lazy should be a better error code here
        }
    }
}

pub fn replay_from_reader<R: Read>(mut reader: R) -> Result<Vec<Value>, DecodeError> {
    //we have to just replay this file and read line by line here and add to the db
    let mut read_buf = BytesMut::with_capacity(1024);
    let mut result: Vec<Value> = Vec::new();
    loop {
        let mut scratch: [u8; 1024] = [0; 1024];
        let n = reader.read(&mut scratch).unwrap();

        if n == 0 {
            if read_buf.has_remaining() {
                debug!(
                    "probably should decode this remaining payload {:?}",
                    read_buf
                );
            }
            break;
        }

        read_buf.extend_from_slice(&scratch[..n]);

        //i want to do a framed iterator for this
        loop {
            if read_buf.is_empty() {
                break;
            }

            match Value::decode(&read_buf) {
                Ok(val) => match val {
                    Some((val, consumed)) => {
                        debug!("Value read from aof data file: {:?}", val);
                        read_buf.advance(consumed);
                        result.push(val);
                    }
                    None => {
                        //This means we dont have enough bytes to do a framed read?
                        break;
                    }
                },
                Err(e) => {
                    error!("todo prop this error as an io error {:?}", e);
                    return Err(e);
                }
            }
        }
    }
    return Ok(result);
}

#[derive(Debug, PartialEq)]
pub enum AofDataFielType {
    Incr,
    Unsupported,
}

#[derive(Debug)]
pub struct AofManifestEntry {
    pub data_file_name: String,
    pub seq: usize,
    pub aof_type: AofDataFielType,
}

#[derive(Debug)]
pub enum AofManifestParseError {
    UnrecognisedField,
    InvalidFormat,
}

pub fn parse_aof_manifest_entry(entry: String) -> Result<AofManifestEntry, AofManifestParseError> {
    let entries: Vec<&str> = entry.split(" ").collect();
    let mut manifest_entry = AofManifestEntry {
        data_file_name: String::new(),
        seq: 0,
        aof_type: Incr,
    };

    for entry in entries.chunks_exact(2) {
        let key = entry.get(0);
        let value = entry.get(1);

        match (key, value) {
            (Some(k), Some(v)) => match k {
                &"file" => {
                    manifest_entry.data_file_name = v.parse().unwrap();
                }
                &"seq" => {
                    manifest_entry.seq = v.parse().unwrap();
                }
                &"type" => match value {
                    Some(v) => match v {
                        &"i" => manifest_entry.aof_type = Incr,
                        _ => manifest_entry.aof_type = Unsupported,
                    },
                    None => manifest_entry.aof_type = Unsupported,
                },
                _ => {
                    return Err(AofManifestParseError::UnrecognisedField);
                }
            },
            _ => {
                return Err(AofManifestParseError::InvalidFormat);
            }
        }
    }
    Ok(manifest_entry)
}

pub fn write_to_aof_file(a: &Args, ctx: &mut Context) -> Result<(), Box<dyn std::error::Error>> {
    let (sender, mut receiver) = mpsc::unbounded_channel::<resp::Value>();

    ctx.attach_aof_producer(sender);

    let args = a.clone();

    tokio::spawn(async move {
        let mut last_synced: Instant = Instant::now();

        let aof_data_file = args.get_aof_data_file(1);
        let aof_file_result = std::fs::File::options().append(true).open(&aof_data_file);

        match aof_file_result {
            Ok(mut aof_file) => {
                while let Some(value) = receiver.recv().await {
                    debug!("Value recieved in AOF channel: {:?}", value);

                    match value.encode(&mut aof_file) {
                        Err(e) => error!("Error writing value {:?} to aof file", e),
                        _ => {}
                    }

                    match args.get_aof_fsync_strategy() {
                        AofFsyncStrategy::EverySec => {
                            let now = Instant::now();
                            if Instant::duration_since(&now, last_synced) == Duration::from_secs(1)
                            {
                                if aof_file.sync_all().is_err() {
                                    error!(
                                        "Error doing an fsync on the aof file in strategy {:?}",
                                        AofFsyncStrategy::EverySec
                                    )
                                }
                                last_synced = now;
                            }
                        }
                        AofFsyncStrategy::Always => {
                            if aof_file.sync_all().is_err() {
                                error!(
                                    "Error doing an fsync on the aof file in strategy {:?}",
                                    AofFsyncStrategy::Always
                                )
                            }
                        }
                        AofFsyncStrategy::Unsupported => {
                            error!("Unsupported fsync strategy");
                        }
                    }
                }
            }
            Err(e) => {
                error!(
                    "Error opening the aof file at {:?} with error {}",
                    &aof_data_file, e
                )
            }
        }
    });
    Ok(())
}

pub fn create_aof_artifacts(args: &Args) -> Result<(), Error> {
    if !args.is_aof_enabled() {
        return Ok(());
    }

    let append_dir = args.dir.join(args.appenddirname.clone());
    debug!("creating appenddir {:?}", append_dir);

    if !std::fs::exists(&append_dir)? {
        debug!("append dir doesnt exist. creating one {:?}", &append_dir);
        std::fs::create_dir(&append_dir)?;
    }

    //lets create the aof file now
    let increment_num = 1; //todo: make it part of ctx idk
    let append_file_path = args.get_aof_data_file(increment_num);
    let append_file_name = format!("{}.{}.incr.aof", args.appendfilename, increment_num);

    if std::fs::exists(&append_file_path)? {
        debug!("append file already exists");
        return Ok(());
    }

    std::fs::File::create_new(&append_file_path)?;
    debug!("creating appendfilename data file {:?}", append_file_path);

    //lets create the manifest file now
    let manifest_file_path = args.get_aof_manifest_file();

    if std::fs::exists(&manifest_file_path)? {
        debug!("manifest file already exists");
        return Ok(());
    }

    std::fs::File::create_new(args.get_aof_manifest_file())?; //create new or create?
    debug!("creating append manifest file {:?}", &manifest_file_path);

    let manifest_file_contents = format!("file {} seq 1 type i", &append_file_name); //TODO: figure out writer
    let mut f = std::fs::File::options()
        .append(true)
        .open(&manifest_file_path)?;
    writeln!(&mut f, "{}", manifest_file_contents)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_aof_manifest_file_parsing() {
        let entry = format!("file {} seq 1 type i", "appendfilename");

        let entry = parse_aof_manifest_entry(entry).unwrap();

        assert_eq!(entry.data_file_name, "appendfilename");
        assert_eq!(entry.seq, 1);
        assert_eq!(entry.aof_type, AofDataFielType::Incr);
    }

    use std::io::Cursor;

    /// A reader that hands out at most `chunk` bytes per `read` call,
    /// no matter how big the caller's buffer is. Forces frames to be
    /// split at awkward places (mid-length-prefix, mid-\r\n, etc.).
    struct ChunkedReader<'a> {
        data: &'a [u8],
        chunk: usize,
    }

    impl Read for ChunkedReader<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let n = self.chunk.min(buf.len()).min(self.data.len());
            buf[..n].copy_from_slice(&self.data[..n]);
            self.data = &self.data[n..];
            Ok(n)
        }
    }

    fn sample_commands() -> Vec<Value> {
        vec![
            Value::array(["SET", "a", "1"]),
            Value::array(["SET", "a_longer_key", "a value with a two-digit length"]),
            Value::array(["INCR", "counter"]),
        ]
    }

    fn encode_all(values: &[Value]) -> Vec<u8> {
        values.iter().flat_map(|v| v.encode_to_vec()).collect()
    }

    #[test]
    fn replays_with_every_possible_chunk_size() {
        let expected = sample_commands();
        let input = encode_all(&expected);

        for chunk in 1..=input.len() {
            let reader = ChunkedReader {
                data: &input,
                chunk,
            };
            let got = replay_from_reader(reader)
                .unwrap_or_else(|e| panic!("chunk size {chunk}: error {e:?}"));
            assert_eq!(got, expected, "chunk size {chunk}");
        }
    }

    #[test]
    fn replays_frame_larger_than_scratch_buffer() {
        // A single value bigger than the 1024-byte scratch, so one frame
        // must be stitched together across several reads.
        let big = "x".repeat(3000);
        let expected = vec![
            Value::array(["SET", "small", "1"]),
            // Owned Strings: Into<Bytes> for &str needs 'static.
            Value::array(["SET".to_string(), "big".to_string(), big]),
            Value::array(["SET", "after", "2"]),
        ];
        let input = encode_all(&expected);

        let got = replay_from_reader(Cursor::new(input)).unwrap();
        assert_eq!(got, expected);
    }

    #[test]
    fn truncated_tail_keeps_complete_commands() {
        let expected = sample_commands();
        let mut input = encode_all(&expected);
        input.truncate(input.len() - 3); // cut the last command mid-frame

        let reader = ChunkedReader {
            data: &input,
            chunk: 7,
        };
        let got = replay_from_reader(reader).unwrap();

        // Assumes "warn and drop the partial tail". If you decide a
        // truncated file should be an error instead, flip this to
        // assert!(replay_from_reader(...).is_err()).
        assert_eq!(got, expected[..expected.len() - 1]);
    }

    #[test]
    fn garbage_between_commands_is_an_error_not_a_hang() {
        let mut input = Value::array(["SET", "a", "1"]).encode_to_vec();
        input.extend_from_slice(b"!garbage\r\n");
        input.extend(Value::array(["SET", "b", "2"]).encode_to_vec());

        let reader = ChunkedReader {
            data: &input,
            chunk: 5,
        };
        assert_eq!(replay_from_reader(reader), Err(DecodeError::UnknownPrefix));
    }

    #[test]
    fn empty_input_replays_nothing() {
        let got = replay_from_reader(Cursor::new(Vec::<u8>::new())).unwrap();
        assert!(got.is_empty());
    }
}
