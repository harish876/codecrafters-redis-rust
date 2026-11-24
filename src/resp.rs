//! RESP (REdis Serialization Protocol) decoding and encoding.
//!
//! Sans-IO: nothing in here touches a socket. Decoding reads from a byte
//! slice the caller owns; encoding writes into anything that implements `Write`.

use crate::resp::Command::{PING, UNSUPPORTED};
use crate::resp::Value::SimpleString;
use std::cmp::max;
use std::io::{self, Write};
use tracing::{debug, info};

#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    SimpleString(String),
    Arrays(Vec<Value>),
    BulkString(String),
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
                return Ok(Some((
                    Value::SimpleString(String::from_utf8_lossy(line).into_owned()),
                    consumed,
                )));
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
                return Ok(Some((
                    Value::BulkString(String::from_utf8_lossy(line).into_owned()),
                    consumed,
                )));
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
            Value::SimpleString(val) => write!(w, "+{}\r\n", val),
            Value::BulkString(val) => write!(w, "${}\r\n{}\r\n", val.len(), val),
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
    ECHO(String),
    UNSUPPORTED,
}

impl Command {
    pub fn try_from(value: &Value) -> Option<Command> {
        // Commands always arrive as an array: [name, args...]
        let Value::Arrays(items) = value else {
            return None;
        };

        match items.as_slice() {
            [Value::BulkString(name), args @ ..] => match name.to_ascii_uppercase().as_str() {
                "PING" => Some(Command::PING),
                "ECHO" => match args {
                    [Value::BulkString(arg)] => Some(Command::ECHO(arg.clone())),
                    _ => None,
                },
                _ => Some(Command::UNSUPPORTED),
            },
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // TODO: e.g. decode(b"+PONG\r\n"), decode of a partial buffer, encode round-trip.
}
