//! RESP (REdis Serialization Protocol) decoding and encoding.
//!
//! Sans-IO: nothing in here touches a socket. Decoding reads from a byte
//! slice the caller owns; encoding writes into anything that implements `Write`.

use crate::resp::Command::{ECHO, PING, UNSUPPORTED};
use crate::resp::InfoArgType::{Replication, UnsupportedInfoArg};
use crate::resp::Value::SimpleString;
use std::cmp::max;
use std::io::{self, Read, Write};
use tracing::{debug, info};

#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    SimpleString(Vec<u8>),
    Arrays(Vec<Value>),
    BulkString(Vec<u8>),
    NullBulkString,
}

#[derive(Debug, PartialEq)]
pub enum DecodeError {
    NotImplemented,
    UnknownPrefix,
}

impl Value {
    /// Try to decode one value from the front of `buf`.
    ///
    /// - `Ok(Some(value)`       — decoded a full value
    /// - `Ok(Some(value,n)`     — decoded a full value, consuming first n bytes (TODO)
    /// - `Ok(None)`             — `buf` holds an incomplete value; read more and retry
    /// - `Err(e)`               — `buf` is malformed
    pub fn decode(buf: &[u8]) -> Result<Option<(Value, usize)>, DecodeError> {
        Value::decode_at(buf, 0)
    }

    fn decode_at(buf: &[u8], pos: usize) -> Result<Option<(Value, usize)>, DecodeError> {
        let Some(_prefix) = buf.get(pos) else {
            return Ok(None);
        };

        let consumed = match buf[pos] {
            b'+' => Value::decode_simple_string(buf, pos + 1),
            b'*' => Value::decode_array(buf, pos + 1),
            b'$' => Value::decode_bulk_string(buf, pos + 1),
            _ => return Err(DecodeError::UnknownPrefix),
        };

        consumed.map(|opt| opt.map(|(value, n)| (value, n + 1)))
    }

    fn decode_simple_string(
        buf: &[u8],
        start: usize,
    ) -> Result<Option<(Value, usize)>, DecodeError> {
        let rest = &buf[start..];
        match rest.windows(2).position(|w| w == b"\r\n") {
            None => Ok(None),
            Some(i) => {
                let line = &rest[..i];
                let consumed = i + 2; //we are at the \r in \r\n
                return Ok(Some((Value::SimpleString(Vec::from(line)), consumed)));
            }
        }
    }

    fn decode_bulk_string(buf: &[u8], start: usize) -> Result<Option<(Value, usize)>, DecodeError> {
        let rest = &buf[start..];
        match rest.windows(2).position(|w| w == b"\r\n") {
            None => Ok(None),
            Some(i) => {
                let str_length: usize = std::str::from_utf8(&rest[..i]).unwrap().parse().unwrap(); //this gives us the length of the string
                let skipped = i + 2;

                let str_line = &rest[skipped..];
                let line = &str_line[..str_length];
                let consumed = skipped + str_length + 2; //we are at the \r in \r\n
                return Ok(Some((Value::BulkString(Vec::from(line)), consumed)));
            }
        }
    }

    //for example: *1\r\n$4\r\nPING\r\n
    fn decode_array(buf: &[u8], start: usize) -> Result<Option<(Value, usize)>, DecodeError> {
        let rest = &buf[start..];
        let mut args: Vec<Value> = Vec::new();
        let mut total_consumed = start;

        match rest.windows(2).position(|w| w == b"\r\n") {
            None => Ok(None),
            Some(i) => {
                let num_elements: usize = std::str::from_utf8(&rest[..i]).unwrap().parse().unwrap(); //this gives us the number of elements
                // args.reserve(num_elements);

                let mut offset = i + 2;

                for _ in 0..num_elements {
                    match Self::decode_at(buf, start + offset)? {
                        Some((val, consumed)) => {
                            args.push(val);
                            offset += consumed;
                        }
                        None => return Ok(None),
                    }
                }
                Ok(Some((Value::Arrays(args), offset)))
            }
        }
    }

    pub fn encode<W: Write>(&self, w: &mut W) -> io::Result<()> {
        match self {
            Value::SimpleString(bytes) => {
                write!(w, "+")?;
                w.write_all(bytes)?;
                w.write_all(b"\r\n") // trailer
            }
            Value::BulkString(bytes) => {
                write!(w, "${}\r\n", bytes.len())?;
                w.write_all(bytes)?; // content: raw bytes, unchanged
                w.write_all(b"\r\n") // trailer
            }
            Value::NullBulkString => {
                write!(w, "$-1\r\n")
            }
            _ => write!(w, "not_implemented, very lazy"),
        }
    }

    pub fn encode_to_vec(&self) -> Vec<u8> {
        let mut write_buf = Vec::new();
        self.encode(&mut write_buf).unwrap();
        return write_buf;
    }
}

#[derive(Debug)]
pub enum Command {
    PING,
    ECHO(Vec<u8>),
    UNSUPPORTED,
    SET(Vec<Value>),
    GET(Vec<Value>),
    INFO(InfoArgType),
}

#[derive(Debug)]
pub enum InfoArgType {
    Replication,
    UnsupportedInfoArg,
}

impl Command {
    pub fn try_from(value: &Value) -> Command {
        let Value::Arrays(items) = value else {
            return Command::UNSUPPORTED;
        };
        let [Value::BulkString(command), args @ ..] = items.as_slice() else {
            return Command::UNSUPPORTED;
        };

        match (command.to_ascii_uppercase().as_slice(), args) {
            (b"PING", []) => Command::PING,
            (b"INFO", [Value::BulkString(arg)]) => match arg.to_ascii_uppercase().as_slice() {
                b"REPLICATION" => Command::INFO(Replication),
                _ => Command::INFO(UnsupportedInfoArg),
            },
            (b"ECHO", [Value::BulkString(response)]) => Command::ECHO(response.to_vec()),
            (b"SET", [args @ ..]) => Command::SET(args.to_vec()),
            (b"GET", [args @ ..]) => Command::GET(args.to_vec()),
            _ => Command::UNSUPPORTED,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // TODO: e.g. decode(b"+PONG\r\n"), decode of a partial buffer, encode round-trip.
}
