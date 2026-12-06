//! RESP (REdis Serialization Protocol) decoding and encoding.
//!
//! Sans-IO: nothing in here touches a socket. Decoding reads from a byte
//! slice the caller owns; encoding writes into anything that implements `Write`.
use crate::resp::Value::SimpleString;
use crate::{Args, Context};
use bytes::Bytes;
use std::cmp::{PartialEq, max, min};
use std::i64;
use std::io::{self, Read, Write};
use std::net::IpAddr;
use tracing::{debug, info};

//TODO: Is there a better option than an annoying Vec<u8>
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    SimpleString(Bytes),
    Integer(i64),
    Arrays(Vec<Value>),
    BulkString(Bytes),
    NullBulkString,
    RdbFile(Bytes),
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
            b':' => Value::decode_integer(buf, pos + 1),
            _ => return Err(DecodeError::UnknownPrefix),
        };

        consumed.map(|opt| opt.map(|(value, n)| (value, n + 1)))
    }

    fn decode_integer(buf: &[u8], start: usize) -> Result<Option<(Value, usize)>, DecodeError> {
        let rest = &buf[start..];
        match rest.windows(2).position(|w| w == b"\r\n") {
            None => Ok(None),
            Some(i) => {
                //the current start could be an option +/- or start of a number
                let value_bytes = if (rest[start] == b'+' || rest[start] == b'-') {
                    &rest[1..i]
                } else {
                    &rest[..i]
                };

                print!(
                    "Value bytes at decode_integer {:?}",
                    std::str::from_utf8(value_bytes.as_ref())
                );
                let value: i64 = std::str::from_utf8(value_bytes.as_ref())
                    .unwrap()
                    .parse()
                    .unwrap();
                let consumed = i + 2;
                return Ok(Some((Value::Integer(value), consumed)));
            }
        }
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
                    Value::SimpleString(Bytes::copy_from_slice(line)),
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
                // content + trailing "\r\n" not fully arrived yet: wait for more bytes
                if str_line.len() < str_length + 2 {
                    return Ok(None);
                }
                let line = &str_line[..str_length];
                let consumed = skipped + str_length + 2; //we are at the \r in \r\n
                return Ok(Some((
                    Value::BulkString(Bytes::copy_from_slice(line)),
                    consumed,
                )));
            }
        }
    }

    pub fn decode_rdb_string(buf: &[u8]) -> Result<Option<(Value, usize)>, DecodeError> {
        if buf.len() == 0 {
            return Ok(None);
        }

        let start: usize = 1;
        let rest = &buf[start..]; // we are looking at the buffer from the start offset, but we haven't skipped the $
        match rest.windows(2).position(|w| w == b"\r\n") {
            None => Ok(None),
            Some(i) => {
                let str_length: usize = std::str::from_utf8(&rest[..i]).unwrap().parse().unwrap(); //this gives us the length of the string
                let skipped = i + 2;

                let str_line = &rest[skipped..];
                // RDB content not fully arrived yet: wait for more bytes
                if str_line.len() < str_length {
                    return Ok(None); //this covers the case where more bytes are needed
                }
                let line = &str_line[..str_length];
                let consumed = skipped + str_length + start;
                return Ok(Some((
                    Value::RdbFile(Bytes::copy_from_slice(line)),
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
            Value::Arrays(args) => {
                let array_len = args.len();
                write!(w, "*{}\r\n", array_len)?;

                for arg in args {
                    arg.encode(w)?;
                }
                Ok(())
            }
            Value::RdbFile(bytes) => {
                write!(w, "${}\r\n", bytes.len())?;
                w.write_all(bytes)?;
                Ok(())
            }
            Value::Integer(value) => {
                write!(w, ":{}\r\n", value)?;
                Ok(())
            }
        }
    }

    pub fn encode_to_vec(&self) -> Vec<u8> {
        let mut write_buf = Vec::new();
        self.encode(&mut write_buf).unwrap();
        return write_buf;
    }

    pub fn simple_string(item: impl Into<Bytes>) -> Value {
        Value::SimpleString(item.into())
    }

    pub fn integer(item: impl Into<Bytes>) -> Value {
        let value = std::str::from_utf8(&*item.into()).unwrap().parse().unwrap(); //revisit this logic
        Value::Integer(value)
    }

    pub fn bulk_string(item: impl Into<Bytes>) -> Value {
        Value::BulkString(item.into())
    }

    pub fn rdb_string(item: impl Into<Bytes>) -> Value {
        Value::RdbFile(item.into())
    }

    pub fn array(items: impl IntoIterator<Item = impl Into<Bytes>>) -> Value {
        Value::Arrays(
            items
                .into_iter()
                .map(|v| Value::BulkString(v.into()))
                .collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::constants;

    #[test]
    fn partial_bulk_string_is_incomplete_not_a_panic() {
        assert_eq!(Value::decode(b"$5\r\nhel"), Ok(None)); // content cut off
        assert_eq!(Value::decode(b"$5\r\nhello"), Ok(None)); // trailing \r\n not here yet
        assert_eq!(
            Value::decode(b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\n12"),
            Ok(None) // last element cut off inside an array
        );
    }

    #[test]
    fn partial_rdb_is_incomplete_not_a_panic() {
        assert_eq!(Value::decode_rdb_string(b"$6\r\nfoo"), Ok(None));
    }

    // TODO: e.g. decode(b"+PONG\r\n"), decode of a partial buffer, encode round-trip.

    #[test]
    fn decodes_ping_command() {
        let input = b"*1\r\n$4\r\nPING\r\n";

        let expected = Value::array(["PING"]);
        let mut buf: Vec<u8> = Vec::new();
        expected.encode(&mut buf).expect("Error while encoding");

        println!("Encoded value: {:?}", std::str::from_utf8(&buf));

        assert_eq!(Value::decode(input), Ok(Some((expected, input.len()))));
    }

    #[test]
    fn decode_positive_integer() {
        let input = b":1000\r\n";

        let expected = Value::Integer(1000);
        let mut buf: Vec<u8> = Vec::new();
        expected.encode(&mut buf).expect("Error while encoding");

        println!("Encoded value: {:?}", std::str::from_utf8(&buf));

        assert_eq!(Value::decode(input), Ok(Some((expected, input.len()))));
    }

    #[test]
    fn decode_positive_integer_with_sign() {
        let input = b":+1000\r\n";

        let expected = Value::Integer(1000);
        let mut buf: Vec<u8> = Vec::new();
        expected.encode(&mut buf).expect("Error while encoding");

        println!("Encoded value: {:?}", std::str::from_utf8(&buf));

        assert_eq!(Value::decode(input), Ok(Some((expected, input.len()))));
    }

    #[test]
    fn decode_negative_integer() {
        let input = b":-1000\r\n";

        let expected = Value::Integer(-1000);
        let mut buf: Vec<u8> = Vec::new();
        expected.encode(&mut buf).expect("Error while encoding");

        println!("Encoded value: {:?}", std::str::from_utf8(&buf));

        assert_eq!(Value::decode(input), Ok(Some((expected, input.len()))));
    }

    #[test]
    fn decode_rdb_string() {
        let mut scratch: Vec<u8> = Vec::new();
        Value::rdb_string("foobar")
            .encode(&mut scratch)
            .expect("Failed to encode RDB file");

        Value::simple_string("OK")
            .encode(&mut scratch)
            .expect("Failed to encode RDB file");

        if let Some((value, consumed)) =
            Value::decode_rdb_string(&scratch).expect("Error decoding RDB string")
        {
            assert_eq!(value, Value::rdb_string("foobar"));
            scratch.drain(..consumed);
        } else {
            panic!("decode for RDB string failed") //maybe not the most idiomatic way to assert a None type
        }

        if let Some((value, consumed)) =
            Value::decode(&scratch).expect("Error decoding simple string after RDB")
        {
            assert_eq!(value, Value::simple_string("OK"));
            scratch.drain(..consumed);
        } else {
            panic!("decode for RDB string failed") //maybe not the most idiomatic way to assert a None type
        }
    }

    #[test]
    #[ignore = "just an exercise"]
    fn chap4_slice_type_exercise() {
        let input1 = "a string with some spaces";
        let input2 = "astringwithnospaces";

        fn first_word(input: &str) -> &str {
            let iter: Vec<&str> = input.split(' ').collect();

            if iter.is_empty() {
                //no spaces found right
                return input;
            }

            iter.first().unwrap()
        }

        assert_eq!(first_word(input1), "a");
        assert_eq!(first_word(input2), input2);
    }
}
