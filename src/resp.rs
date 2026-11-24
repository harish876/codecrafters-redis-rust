//! RESP (REdis Serialization Protocol) decoding and encoding.
//!
//! Sans-IO: nothing in here touches a socket. Decoding reads from a byte
//! slice the caller owns; encoding writes into anything that implements `Write`.

use crate::resp::Command::PING;
use std::io::{self, Write};

pub const PONG: &[u8] = b"+PONG\r\n";

#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    SimpleString(String),
}

/// Why decoding failed. "Not enough bytes yet" is NOT an error; see `Value::decode`.
#[derive(Debug, PartialEq)]
pub enum DecodeError {
    // TODO: add variants as you discover failure cases (bad prefix, bad length, ...)
    NotImplemented,
}

impl Value {
    /// Try to decode one value from the front of `buf`.
    ///
    /// - `Ok(Some(value)`       — decoded a full value
    /// - `Ok(Some(value,n)`     — decoded a full value, consuming first n bytes (TODO)
    /// - `Ok(None)`             — `buf` holds an incomplete value; read more and retry
    /// - `Err(e)`               — `buf` is malformed
    pub fn decode(buf: &[u8]) -> Result<Option<Value>, DecodeError> {
        //TODO: Actually decode bytes here placeholder for now
        Ok(Some(Value::SimpleString("PING".to_string())))
    }

    /// Write this value's RESP encoding into `w`.
    pub fn encode<W: Write>(&self, w: &mut W) -> io::Result<()> {
        match self {
            Value::SimpleString(val) => write!(w, "+{}\r\n", val),
        }
    }

    /// Convenience: encode into a fresh `Vec<u8>` (allocates; handy for tests).
    pub fn encode_to_vec(&self) -> Vec<u8> {
        let mut write_buf = Vec::new();
        self.encode(&mut write_buf).unwrap();
        return write_buf;
    }
}

#[derive(Debug)]
pub enum Command {
    PING,
}

impl Command {
    pub fn try_from(value: Value) -> Option<Command> {
        return Some(PING);

        // match value {
        //     Value::SimpleString(v) => {
        //         if (v.contains("PING")) {
        //             return Some(PING);
        //         }
        //     }
        // }
        // return None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // TODO: e.g. decode(b"+PONG\r\n"), decode of a partial buffer, encode round-trip.
}
