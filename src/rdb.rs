pub(crate) use crate::db::{Entry, LengthEncoded, Ttl, TtlUnit};
use crate::rdb::RdbError::{InvalidRdbFile, NotImplemented, NotSupported};
use crate::server::{Args, Context};
use bytes::{Buf, Bytes, BytesMut};
use std::collections::HashMap;
use std::fmt::{Debug, Display, Formatter, Pointer, Write};
use std::io::{BufReader, BufWriter, Write as IOWrite};
use std::ops::{BitAnd, BitAndAssign, BitOrAssign, BitXor};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, UNIX_EPOCH};
use std::{io, u16};
use tokio::fs;
use tokio::io::AsyncBufRead;
use tracing::{debug, error};
//RdbFile should probably be a inner: Bytes

/*
RDB File format

----------------------------#
52 45 44 49 53              # Magic String "REDIS"
30 30 30 33                 # RDB Version Number as ASCII string. "0003" = 3
----------------------------
FA                          # Auxiliary field
$string-encoded-key         # May contain arbitrary metadata
$string-encoded-value       # such as Redis version, creation time, used memory, ...
----------------------------
FE 00                       # Indicates database selector. db number = 00
FB                          # Indicates a resizedb field
$length-encoded-int         # Size of the corresponding hash table
$length-encoded-int         # Size of the corresponding expire hash table
----------------------------# Key-Value pair starts
FD $unsigned-int            # "expiry time in seconds", followed by 4 byte unsigned int
$value-type                 # 1 byte flag indicating the type of value
$string-encoded-key         # The key, encoded as a redis string
$encoded-value              # The value, encoding depends on $value-type
----------------------------
FC $unsigned long           # "expiry time in ms", followed by 8 byte unsigned long
$value-type                 # 1 byte flag indicating the type of value
$string-encoded-key         # The key, encoded as a redis string
$encoded-value              # The value, encoding depends on $value-type
----------------------------
$value-type                 # key-value pair without expiry
$string-encoded-key
$encoded-value
----------------------------
FE $length-encoding         # Previous db ends, next db starts.
----------------------------
...                         # Additional key-value pairs, databases, ...

FF                          ## End of RDB file indicator
8-byte-checksum             ## CRC64 checksum of the entire file.
*/

const HEADER: &[u8; 9] = b"REDIS0011";
const REDIS_VERSION_KEY: Bytes = Bytes::from_static(b"redis-ver");
const REDIS_VERSION: Bytes = Bytes::from_static(b"6.0.16");
const METADATA_SUBSECTION_HEADER: u8 = 0xFA;

pub struct RdbFile<B: Buf> {
    inner: B,
}

pub enum RdbState {
    Header,
    Metadata,
    Data,
    Eof,
    None,
    Done,
}

pub struct Rdb {
    pub state: RdbState, //TODO: use this to enforce sequential method calls header->md->data->eof
    pub header: RdbHeader,
    pub metadata: RdbMetadata,
    pub data: RdbData,
    pub eof: RdbEof,
}
#[derive(Debug)]
pub enum RdbError {
    InvalidRdbFile,
    NotImplemented,
    NotEnoughBytes,
    NotSupported,
}

pub struct RdbHeader {
    version: Bytes,
}

impl RdbHeader {
    /// "REDIS" followed by the 4-character version, e.g. "REDIS0011".
    pub fn encode<W: std::io::Write>(&self, w: &mut W) -> io::Result<()> {
        if self.version.len() != 4 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "RDB version must be exactly 4 bytes",
            ));
        }
        w.write_all(b"REDIS")?;
        w.write_all(&self.version)
    }
}

impl Rdb {
    /// Write a whole RDB file: header, metadata, databases, then FF + checksum.
    pub fn encode<W: std::io::Write>(&self, w: &mut W) -> io::Result<()> {
        self.header.encode(w)?;
        self.metadata.encode(w)?;
        self.data.encode(w)?;
        self.eof.encode(w)
    }
}

pub struct RdbMetadata {
    inner: Vec<Entry>,
}

impl RdbMetadata {
    pub fn new() -> Self {
        return RdbMetadata { inner: Vec::new() };
    }

    pub fn with_rdb_entries(entries: impl Into<Vec<Entry>>) -> Self {
        return RdbMetadata {
            inner: entries.into(),
        };
    }

    /// Each attribute is its own subsection: FA <name> <value>.
    /// (No value-type byte and no expiry, unlike a database entry.)
    pub fn encode<W: std::io::Write>(&self, w: &mut W) -> io::Result<()> {
        for entry in &self.inner {
            w.write_all(&[METADATA_SUBSECTION_HEADER])?;
            write_string(w, &entry.key)?;
            write_string(w, &entry.value)?;
        }
        Ok(())
    }
}

//TODO: Revisit
/// Write a string: its size, then its bytes.
/// Always the plain form: the C0/C1/C2 integer forms are only an optimization,
/// and the decoder reads both.
pub(crate) fn write_string<W: std::io::Write>(w: &mut W, bytes: &[u8]) -> io::Result<()> {
    write_size(w, bytes.len())?;
    w.write_all(bytes)
}

//return an iterator so we can do nice filter and map
#[derive(Debug)]
pub struct RdbData {
    pub subsections: Vec<RdbDataSubsection>,
}

impl RdbData {
    pub fn new() -> Self {
        return Self {
            subsections: Vec::new(),
        };
    }

    pub fn with_subsections(subsections: Vec<RdbDataSubsection>) -> Self {
        return Self { subsections };
    }

    /// Every database subsection, in order. Zero databases writes nothing.
    pub fn encode<W: std::io::Write>(&self, w: &mut W) -> io::Result<()> {
        for subsection in &self.subsections {
            subsection.encode(w)?;
        }
        Ok(())
    }

    pub fn encode_snapshot<W: std::io::Write>(
        snapshot: &HashMap<Bytes, Entry>,
        w: &mut W,
    ) -> io::Result<()> {
        w.write_all(&[0xFE])?;
        write_size(w, 0)?; //TODO figure this out

        let total = snapshot.len();
        let with_expiry = snapshot.iter().filter(|&(_, e)| e.ttl.is_some()).count();
        w.write_all(&[0xFB])?;
        write_size(w, total)?;
        write_size(w, with_expiry)?;

        for (key, entry) in snapshot {
            entry.encode(w)?;
        }

        Ok(())
    }
}
#[derive(Debug)]
pub struct RdbDataSubsection {
    pub db_number: usize,
    pub hash_table_size: usize,
    pub hash_table_expiry_size: usize,
    pub entries: Vec<Entry>,
}

impl RdbDataSubsection {
    pub fn new() -> Self {
        RdbDataSubsection {
            db_number: 0,
            hash_table_size: 0,
            hash_table_expiry_size: 0,
            entries: Vec::new(),
        }
    }

    /// FE <db index>  FB <total keys> <keys with expiry>  <entries…>
    ///
    /// The FB sizes are computed from `entries`, not taken from the stored fields,
    /// so the header always matches what is actually written.
    pub fn encode<W: std::io::Write>(&self, w: &mut W) -> io::Result<()> {
        w.write_all(&[0xFE])?;
        write_size(w, self.db_number)?;

        let total = self.entries.len();
        let with_expiry = self.entries.iter().filter(|e| e.ttl.is_some()).count();
        w.write_all(&[0xFB])?;
        write_size(w, total)?;
        write_size(w, with_expiry)?;

        for entry in &self.entries {
            entry.encode(w)?;
        }
        Ok(())
    }
}

//TODO: Revisit: collocate with read_size
/// Write `len` with RDB size encoding (the inverse of `length_encoded`'s size part):
/// 0b00 → 6 bits, 0b01 → 14 bits big-endian, 0b10 → 32 bits big-endian.
fn write_size<W: std::io::Write>(w: &mut W, len: usize) -> io::Result<()> {
    if len < 1 << 6 {
        w.write_all(&[len as u8]) // 0b00xxxxxx
    } else if len < 1 << 14 {
        w.write_all(&[0x40 | (len >> 8) as u8, (len & 0xFF) as u8]) // 0b01xxxxxx xxxxxxxx
    } else {
        let len = u32::try_from(len).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "string too long for RDB size encoding",
            )
        })?;
        w.write_all(&[0x80])?; // 0b10000000, then 4 bytes big-endian
        w.write_all(&len.to_be_bytes())
    }
}

pub struct RdbEof {
    crc_checksum: u64,
}

impl RdbEof {
    /// FF followed by the 8-byte CRC64 of everything before it.
    /// Redis stores the checksum little-endian; 0 means "checksum disabled",
    /// which Redis accepts on load.
    pub fn encode<W: std::io::Write>(&self, w: &mut W) -> io::Result<()> {
        w.write_all(&[0xFF])?;
        w.write_all(&self.crc_checksum.to_le_bytes())
    }
}

macro_rules! need {
    ($buf:expr, $n:expr) => {
        need!($buf, $n, "RDB: needed {} bytes, got only {}", $n, $buf.remaining())
    };
    ($buf:expr, $n:expr, $($msg:tt)+) => {
        if $buf.remaining() < $n {
            error!($($msg)+);
            return Err(RdbError::NotEnoughBytes);
        }
    };
}
impl RdbFile<Bytes> {
    pub fn from_vec(data: Vec<u8>) -> Self {
        RdbFile {
            inner: Bytes::from(data),
        } // takes over the Vec's buffer: no copy
    }
    pub fn new(path_buf: PathBuf) -> io::Result<Self> {
        let path = path_buf.as_path();
        let file_contents: Vec<u8> = std::fs::read(path)?;

        Ok(RdbFile {
            inner: Bytes::from(file_contents),
        })
    }
    pub fn from_args(args: Arc<Args>) -> io::Result<Self> {
        let path = args.dir.join(args.dbfilename.clone());
        let file_contents: Vec<u8> = std::fs::read(&path)?;
        Ok(RdbFile {
            inner: Bytes::from(file_contents),
        })
    }

    pub fn decode(mut self) -> Result<Rdb, RdbError> {
        let header = self.header()?;
        let metadata = self.metadata()?;
        let data = self.data()?;
        let eof = self.eof()?;

        Ok(Rdb {
            state: RdbState::Done,
            header,
            metadata,
            data,
            eof,
        })
    }

    fn next_byte(&self) -> Option<u8> {
        if (self.inner.is_empty()) {
            return None;
        }
        self.inner.first().copied()
    }

    pub fn header(&mut self) -> Result<RdbHeader, RdbError> {
        need!(
            &mut self.inner,
            9,
            "Error parsing RDB File header. Needed 9 bytes, got only {}",
            self.inner.remaining()
        );
        let magic_string = take_bytes(&mut self.inner, 5)?;
        if magic_string.as_ref() != b"REDIS" {
            return Err(InvalidRdbFile);
        }
        let version = self.inner.copy_to_bytes(4);
        Ok(RdbHeader { version })
    }
    pub fn metadata(&mut self) -> Result<RdbMetadata, RdbError> {
        let mut subsections: Vec<Entry> = Vec::new();
        while self.next_byte() == Some(0xFA) {
            self.inner.advance(1);
            let name = self.length_encoded()?;
            let value = self.length_encoded()?;
            subsections.push(Entry::rdb_new(name, value));
        }
        Ok(RdbMetadata { inner: subsections })
    }
    //TODO: figure out an iterator. Gotta go shower so later
    pub fn data(&mut self) -> Result<RdbData, RdbError> {
        let mut results: Vec<RdbDataSubsection> = Vec::new();
        while self.next_byte() == Some(0xFE) {
            let mut subsection = RdbDataSubsection::new();
            self.inner.advance(1); // consume FE
            subsection.db_number = self.read_size()?; // size encoded, not a single byte

            // Optional hash table sizes. Kept as information only: the loop below
            // follows the bytes, so a missing or wrong FB can't make it misparse.
            if self.next_byte() == Some(0xFB) {
                self.inner.advance(1); // consume FB
                subsection.hash_table_size = self.read_size()?; // total keys
                subsection.hash_table_expiry_size = self.read_size()?; // how many OF THOSE have an expiry
            }

            // One entry per iteration, for as long as the next byte starts an entry.
            // Stops at the next FE (another database), FF (end of file), or the end of input.
            while matches!(self.next_byte(), Some(0xFC) | Some(0xFD) | Some(0x00)) {
                // Optional expiry: an ABSOLUTE Unix timestamp, so it's added to UNIX_EPOCH,
                // not to now.
                let mut expiry: Option<Ttl> = None;
                if self.next_byte() == Some(0xFC) {
                    self.inner.advance(1); // consume FC
                    let millis = take_u64(&mut self.inner, Endianness::LITTLE)?;
                    expiry = Some(Ttl {
                        unit: TtlUnit::MILLIS,
                        expiry: UNIX_EPOCH + Duration::from_millis(millis),
                    });
                } else if self.next_byte() == Some(0xFD) {
                    self.inner.advance(1); // consume FD
                    let secs = take_u32(&mut self.inner, Endianness::LITTLE)?;
                    expiry = Some(Ttl {
                        unit: TtlUnit::SEC,
                        expiry: UNIX_EPOCH + Duration::from_secs(secs as u64),
                    });
                }

                // Value type, then key and value.
                let value_type = take_u8(&mut self.inner, Endianness::BIG)?;
                match value_type {
                    0 => {
                        // STRING
                        let name = self.length_encoded()?;
                        let value = self.length_encoded()?;
                        subsection
                            .entries
                            .push(Entry::rdb_with_ttl(name, value, expiry));
                    }
                    _ => return Err(NotImplemented), // lists, sets, hashes, ...
                }
            }
            results.push(subsection);
        }
        Ok(RdbData::with_subsections(results))
    }

    pub fn eof(&mut self) -> Result<RdbEof, RdbError> {
        // FF must be here, and must be consumed before reading the checksum.
        if self.next_byte() != Some(0xFF) {
            return Err(InvalidRdbFile);
        }
        self.inner.advance(1); // consume FF
        Ok(RdbEof {
            // CRC64 of the file, stored little-endian (0 = checksum disabled)
            crc_checksum: take_u64(&mut self.inner, Endianness::LITTLE)?,
        })
    }
    //TODO: Revisit -> copy_last_n_bits can be replaced with a mask
    /// Read a size-encoded number on its own: the database index and the FB hash
    /// table sizes. Same rules as `length_encoded`, but no string body follows.
    pub fn read_size(&mut self) -> Result<usize, RdbError> {
        let len_byte = take_u8(&mut self.inner, Endianness::BIG)?;
        let mut len = 0;

        match len_byte >> 6 {
            0b00 => {
                /* If the first two bits are 0b00:
                The length is the remaining 6 bits of the byte.
                In this example, the length is 10: */

                len = usize::from(len_byte);
            }
            0b01 => {
                /* If the first two bits are 0b01:
                The length is the next 14 bits
                (remaining 6 bits in the first byte, combined with the next byte),
                in big-endian (read left-to-right).
                In this example, the length is 700: */

                need!(
                    &mut self.inner,
                    1,
                    "Not enough bytes to decode size {}",
                    self.inner.remaining()
                );
                let mut result: u16 = 0;
                let remaining = copy_last_n_bits(len_byte, 6);
                let next_byte = take_u8(&mut self.inner, Endianness::BIG)?;

                let len_bytes = Bytes::from_iter([remaining, next_byte]); //14 bits
                len = u16::from_be_bytes(*len_bytes.as_array().unwrap()) as usize; //aha

                //TODO: more elegant solution
                //result = ((0b00111111 & len_byte) | next_byte) as u16; //oh or with first 6 bits
                //len = result as usize;
            }
            0b10 => {
                /* If the first two bits are 0b10:
                Ignore the remaining 6 bits of the first byte.
                The length is the next 4 bytes, in big-endian (read left-to-right).
                In this example, the length is 17000: */

                need!(
                    &mut self.inner,
                    4,
                    "Not enough bytes to decode size {}",
                    self.inner.remaining()
                );
                let len_bytes = take_u32(&mut self.inner, Endianness::BIG)?;
                len = len_bytes as usize; //aha
            }
            0b11 => {
                /* If the first two bits are 0b11:
                The remaining 6 bits specify a type of string encoding.
                That's a string format, not a size. */
                return Err(InvalidRdbFile);
            }
            _ => {}
        }
        Ok(len)
    }

    pub fn length_encoded(&mut self) -> Result<LengthEncoded, RdbError> {
        let len_byte = take_u8(&mut self.inner, Endianness::BIG)?;
        let mut len = 0;

        match len_byte >> 6 {
            0b00 => {
                /* If the first two bits are 0b00:
                The length is the remaining 6 bits of the byte.
                In this example, the length is 10: */

                len = usize::from(len_byte);
            }
            0b01 => {
                /* If the first two bits are 0b01:
                The length is the next 14 bits
                (remaining 6 bits in the first byte, combined with the next byte),
                in big-endian (read left-to-right).
                In this example, the length is 700: */

                need!(
                    &mut self.inner,
                    1,
                    "Not enough bytes to decode length of encoded string {}",
                    self.inner.remaining()
                );
                let remaining = copy_last_n_bits(len_byte, 6);
                let next_byte = take_u8(&mut self.inner, Endianness::BIG)?;

                let len_bytes = Bytes::from_iter([remaining, next_byte]); //14 bits
                len = u16::from_be_bytes(*len_bytes.as_array().unwrap()) as usize; //aha
            }
            0b10 => {
                /* If the first two bits are 0b10:
                Ignore the remaining 6 bits of the first byte.
                The length is the next 4 bytes, in big-endian (read left-to-right).
                In this example, the length is 17000: */

                need!(
                    &mut self.inner,
                    4,
                    "Not enough bytes to decode length of encoded string {}",
                    self.inner.remaining()
                );
                let len_bytes = take_u32(&mut self.inner, Endianness::BIG)?;
                len = len_bytes as usize; //aha
            }
            0b11 => {
                /* If the first two bits are 0b11:
                The remaining 6 bits specify a type of string encoding.
                See string encoding section. */
                return self.string_encoded(len_byte);
            }
            _ => {}
        }
        Ok(LengthEncoded {
            inner: take_bytes(&mut self.inner, len)?,
            size: len,
        })
    }

    pub fn string_encoded(&mut self, len_byte: u8) -> Result<LengthEncoded, RdbError> {
        let mut result = LengthEncoded {
            inner: Bytes::new(),
            size: 0,
        };

        match len_byte {
            0xC0 => {
                /* The 0xC0 size indicates the string is an 8-bit integer.
                In this example, the string is "123". */
                need!(
                    &mut self.inner,
                    1,
                    "Not enough bytes to decode length of string encoded: 0xC0 format{}",
                    self.inner.remaining()
                );
                let bytes = take_u8(&mut self.inner, Endianness::BIG)?;

                result.inner = Bytes::from(bytes.to_string());
                result.size = 1;
            }
            0xC1 => {
                /* The 0xC1 size indicates the string is a 16-bit integer.
                The remaining bytes are in little-endian (read right-to-left).
                In this example, the string is "12345". */
                need!(
                    &mut self.inner,
                    2,
                    "Not enough bytes to decode length of string encoded: 0xC1 format{}",
                    self.inner.remaining()
                );

                let bytes = take_u16(&mut self.inner, Endianness::LITTLE)?;

                result.inner = Bytes::from(bytes.to_string());
                result.size = 2;
            }
            0xC2 => {
                /* The 0xC2 size indicates the string is a 32-bit integer.
                The remaining bytes are in little-endian (read right-to-left),
                In this example, the string is "1234567". */

                let bytes = take_u32(&mut self.inner, Endianness::LITTLE)?;

                result.inner = Bytes::from(bytes.to_string());
                result.size = 4;
            }
            0xC3 => {
                return Err(NotSupported);
            }
            _ => {
                return Err(NotSupported);
            }
        }

        Ok(result)
    }
}
pub fn save_rdb_file(args: Arc<Args>, snapshot: HashMap<Bytes, Entry>) -> io::Result<()> {
    let new_file_name = format!("{}_new", args.dbfilename);
    let mut new_file_path = PathBuf::new();
    new_file_path.push(args.dir.clone());
    new_file_path.push(new_file_name);
    let file_result = std::fs::File::create_new(new_file_path);

    match file_result {
        Ok(f) => {
            let mut writer = BufWriter::new(f);
            //WRITE HEADER
            writer.write(HEADER)?;

            //WRITE METADATA
            let entry = Entry::new(REDIS_VERSION_KEY, REDIS_VERSION);
            let metadata = RdbMetadata::with_rdb_entries(vec![entry]);
            metadata.encode(&mut writer)?;

            RdbData::encode_snapshot(&snapshot, &mut writer)?;

            let eof = RdbEof {
                crc_checksum: 0, //todo
            };

            eof.encode(&mut writer)?;
            writer.flush()?;
            //TODO: rename file and replace old one
        }
        Err(e) => {
            error!("error creating a new temp file for db snapshot {}", e);
        }
    }

    error!("No directory or dbfilename passed into save_rdb_file");
    Ok(())
}

pub enum Endianness {
    BIG,
    LITTLE,
}

//we could make a nice little take<T> probably
/// Take the next `n` bytes as a `Bytes`, and move past them.
/// On a `Bytes` cursor, this is a refcounted slice of the same buffer: no copy.
fn take_bytes(buf: &mut impl Buf, n: usize) -> Result<Bytes, RdbError> {
    need!(buf, n);
    Ok(buf.copy_to_bytes(n))
}

fn take_u8(buf: &mut impl Buf, endianess: Endianness) -> Result<u8, RdbError> {
    need!(buf, 1);
    match endianess {
        Endianness::BIG => Ok(u8::from_be(buf.get_u8())),
        Endianness::LITTLE => Ok(u8::from_le(buf.get_u8())),
    }
}

fn take_u16(buf: &mut impl Buf, endianess: Endianness) -> Result<u16, RdbError> {
    need!(buf, 2);
    match endianess {
        Endianness::BIG => Ok(buf.get_u16()), //big endian,
        Endianness::LITTLE => Ok(buf.get_u16_le()),
    }
}

fn take_u32(buf: &mut impl Buf, endianess: Endianness) -> Result<u32, RdbError> {
    need!(buf, 4);
    match endianess {
        Endianness::BIG => Ok(buf.get_u32()), //big endian
        Endianness::LITTLE => Ok(buf.get_u32_le()),
    }
}

fn take_u64(buf: &mut impl Buf, endianess: Endianness) -> Result<u64, RdbError> {
    need!(buf, 8);
    match endianess {
        Endianness::BIG => Ok(buf.get_u64()), //big endian
        Endianness::LITTLE => Ok(buf.get_u64_le()),
    }
}

fn copy_last_n_bits(input: u8, right: i32) -> u8 {
    let mut result = 0;
    let mut idx = right - 1;
    while (idx >= 0) {
        let mask: u8 = (1 << idx);
        if (mask & input == mask) {
            result.bitor_assign(mask);
        }
        idx -= 1;
    }
    return result;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::constants;
    use clap::error::ContextValue::String;

    #[test]
    fn test_valid_header_version_parsing() {
        let data = b"REDIS0011".to_vec();
        let mut rdb_file_handle = RdbFile::from_vec(data);
        let result = rdb_file_handle.header();

        assert_eq!(result.unwrap().version, "0011");
    }

    #[test]
    fn test_invalid_header_parsing() {
        let data = b"REDID0011".to_vec();
        let mut rdb_file_handle = RdbFile::from_vec(data);
        let result = rdb_file_handle.header();
        assert!(result.is_err());
    }

    #[test]
    fn test_metadata_parsing() {
        let data = vec![
            0xFA, 0x09, 0x72, 0x65, 0x64, 0x69, 0x73, 0x2D, 0x76, 0x65, 0x72, 0x06, 0x36, 0x2E,
            0x30, 0x2E, 0x31, 0x36,
        ];
        let mut rdb_file_handle = RdbFile::from_vec(data);
        let result = rdb_file_handle.metadata();
        match result {
            Ok(md) => {
                for s in md.inner {
                    println!("RDB Metadata entries: {:?}", s);
                }
            }
            Err(e) => {
                println!("Error in parsing metadata: {:?}", e)
            }
        }
    }

    /// Claude: A size prefix followed by a body of `len` bytes, the way a real string is laid out.
    fn sized_string(size_prefix: &[u8], len: usize) -> Vec<u8> {
        let mut data = size_prefix.to_vec();
        data.extend((0..len).map(|i| b'a' + (i % 26) as u8)); // "abc…zabc…"
        data
    }

    #[test]
    fn test_string_encoding_length_00() {
        // 0x0A = 0b00_001010 → 6-bit size: 10
        let data = sized_string(&[0x0A], 10);
        let mut rdb_file_handle = RdbFile::from_vec(data);
        let value = RdbFile::length_encoded(&mut rdb_file_handle).unwrap();
        assert_eq!(value.size, 10);
        assert_eq!(value.inner.as_ref(), b"abcdefghij");
        assert_eq!(rdb_file_handle.inner.remaining(), 0); // consumed the whole string
    }

    #[test]
    fn test_string_encoding_length_10() {
        // 0x80 = 0b10_000000 → 32-bit big-endian size follows: 00 00 42 68 = 17000
        let data = sized_string(&[0x80, 0x00, 0x00, 0x42, 0x68], 17000);
        let mut rdb_file_handle = RdbFile::from_vec(data);
        let value = RdbFile::length_encoded(&mut rdb_file_handle).unwrap();
        assert_eq!(value.size, 17000);
        assert_eq!(value.inner.len(), 17000);
        assert_eq!(rdb_file_handle.inner.remaining(), 0);
    }

    #[test]
    fn test_string_encoding_length_01() {
        // 0x42 0xBC = 0b01_000010 10111100 → 14-bit big-endian size: 0x02BC = 700
        let data = sized_string(&[0x42, 0xBC], 700);
        let mut rdb_file_handle = RdbFile::from_vec(data);
        let value = RdbFile::length_encoded(&mut rdb_file_handle).unwrap();
        assert_eq!(value.size, 700);
        assert_eq!(value.inner.len(), 700);
        assert_eq!(rdb_file_handle.inner.remaining(), 0);
    }

    #[test]
    fn test_string_encoding_body_cut_off_is_an_error() {
        // size says 10, but only 3 bytes of body follow
        let data = sized_string(&[0x0A], 3);
        let mut rdb_file_handle = RdbFile::from_vec(data);
        assert!(RdbFile::length_encoded(&mut rdb_file_handle).is_err());
    }

    #[test]
    fn test_string_encoding_length_11_0xc0() {
        let data = vec![0xC0, 0x7B];
        let mut rdb_file_handle = RdbFile::from_vec(data);
        let value = RdbFile::length_encoded(&mut rdb_file_handle).unwrap();
        assert_eq!(value.size, 1);
        assert_eq!(value.inner.iter().as_slice(), b"123");
    }

    #[test]
    fn test_string_encoding_length_11_0xc1() {
        let data = vec![0xC1, 0x39, 0x30];
        let mut rdb_file_handle = RdbFile::from_vec(data);
        let value = RdbFile::length_encoded(&mut rdb_file_handle).unwrap();
        assert_eq!(value.size, 2);
        assert_eq!(value.inner.iter().as_slice(), b"12345");
    }

    #[test]
    fn test_string_encoding_length_11_0xc2() {
        let data = vec![0xC2, 0x87, 0xD6, 0x12, 0x00];
        let mut rdb_file_handle = RdbFile::from_vec(data);
        let value = RdbFile::length_encoded(&mut rdb_file_handle).unwrap();
        assert_eq!(value.size, 4);
        assert_eq!(value.inner.iter().as_slice(), b"1234567");
    }

    #[test]
    fn test_string_encoding() {
        let data = vec![
            0x0D, 0x48, 0x65, 0x6C, 0x6C, 0x6F, 0x2C, 0x20, 0x57, 0x6F, 0x72, 0x6C, 0x64, 0x21,
        ];
        let mut rdb_file_handle = RdbFile::from_vec(data);
        let value = RdbFile::length_encoded(&mut rdb_file_handle).unwrap();
        assert_eq!(value.size, 13);
        assert_eq!(value.inner.iter().as_slice(), b"Hello, World!");
    }

    #[test]
    fn test_data_section() {
        // The stage's database example, byte for byte (FB 03 02: 3 keys, 2 of them with expiry).
        let data = vec![
            0xFE, 0x00, 0xFB, 0x03, 0x02, 0x00, 0x06, 0x66, 0x6F, 0x6F, 0x62, 0x61, 0x72, 0x06,
            0x62, 0x61, 0x7A, 0x71, 0x75, 0x78, 0xFC, 0x15, 0x72, 0xE7, 0x07, 0x8F, 0x01, 0x00,
            0x00, 0x00, 0x03, 0x66, 0x6F, 0x6F, 0x03, 0x62, 0x61, 0x72, 0xFD, 0x52, 0xED, 0x2A,
            0x66, 0x00, 0x03, 0x62, 0x61, 0x7A, 0x03, 0x71, 0x75, 0x78,
        ];
        let mut rdb_file_handle = RdbFile::from_vec(data);
        let data = rdb_file_handle.data().unwrap();

        assert_eq!(data.subsections.len(), 1);
        let db = &data.subsections[0];
        assert_eq!(db.db_number, 0);
        assert_eq!(db.hash_table_size, 3);
        assert_eq!(db.hash_table_expiry_size, 2);
        assert_eq!(db.entries.len(), 3);

        assert_eq!(db.entries[0].key.as_ref(), b"foobar");
        assert_eq!(db.entries[0].value.as_ref(), b"bazqux");
        assert!(db.entries[0].ttl.is_none());

        // FC: absolute Unix time in ms
        assert_eq!(db.entries[1].key.as_ref(), b"foo");
        let ttl = db.entries[1].ttl.as_ref().unwrap();
        assert_eq!(
            ttl.expiry,
            UNIX_EPOCH + Duration::from_millis(1713824559637)
        );

        // FD: absolute Unix time in seconds
        assert_eq!(db.entries[2].key.as_ref(), b"baz");
        let ttl = db.entries[2].ttl.as_ref().unwrap();
        assert_eq!(ttl.expiry, UNIX_EPOCH + Duration::from_secs(1714089298));

        // both expiries are in 2024: already expired
        assert!(db.entries[1].is_expired());
        assert!(db.entries[2].is_expired());

        assert_eq!(rdb_file_handle.inner.remaining(), 0);
    }

    #[test]
    fn test_eof_consumes_ff_then_reads_checksum() {
        // the stage's example checksum: FF 89 3b b7 4e f8 0f 77 19 (little-endian)
        let data = vec![0xFF, 0x89, 0x3b, 0xb7, 0x4e, 0xf8, 0x0f, 0x77, 0x19];
        let mut rdb_file_handle = RdbFile::from_vec(data);
        let eof = rdb_file_handle.eof().unwrap();
        assert_eq!(eof.crc_checksum, 0x19770ff84eb73b89);
        assert_eq!(rdb_file_handle.inner.remaining(), 0);
    }

    #[test]
    fn test_eof_requires_ff() {
        let mut rdb_file_handle = RdbFile::from_vec(vec![0x00; 9]);
        assert!(rdb_file_handle.eof().is_err());
    }

    #[test]
    fn test_decode_fixture_dump_rdb() {
        // tests/fixtures/dump.rdb: 4 keys, covering every encoding this stage uses
        let data = include_bytes!("../tests/fixtures/dump.rdb").to_vec();
        let rdb = RdbFile::from_vec(data).decode().unwrap();
        let entries = &rdb.data.subsections[0].entries;

        assert_eq!(entries.len(), 4);
        let keys: Vec<&[u8]> = entries.iter().map(|e| e.key.as_ref()).collect();
        assert_eq!(keys, vec![&b"foobar"[..], b"foo", b"baz", b"num"]);

        // C0 7B → the string "123"
        assert_eq!(entries[3].value.as_ref(), b"123");
        // foo (FC) and baz (FD) expire in 2100
        assert!(!entries[1].is_expired());
        assert!(!entries[2].is_expired());
    }

    #[test]
    fn test_decode_fixture_expired_rdb() {
        // tests/fixtures/expired.rdb: "alive" expires in 2100, "expired" in April 2024
        let data = include_bytes!("../tests/fixtures/expired.rdb").to_vec();
        let rdb = RdbFile::from_vec(data).decode().unwrap();
        let entries = &rdb.data.subsections[0].entries;

        assert_eq!(entries.len(), 2); // the parser returns both...
        assert!(!entries[0].is_expired());
        assert!(entries[1].is_expired()); // ...and the loader skips this one
    }

    #[test]
    fn test_read_size_for_indexes_and_table_sizes() {
        assert_eq!(RdbFile::from_vec(vec![0x0A]).read_size().unwrap(), 10);
        assert_eq!(
            RdbFile::from_vec(vec![0x42, 0xBC]).read_size().unwrap(),
            700
        );
        assert_eq!(
            RdbFile::from_vec(vec![0x80, 0x00, 0x00, 0x42, 0x68])
                .read_size()
                .unwrap(),
            17000
        );
        // 0b11 is a string format, not a size
        assert!(RdbFile::from_vec(vec![0xC0]).read_size().is_err());
    }

    #[test]
    fn test_eof_section() {
        let data = vec![0xFF, 0x89, 0x3b, 0xb7, 0x4e, 0xf8, 0x0f, 0x77, 0x19];
        let mut rdb_file_handle = RdbFile::from_vec(data);
        let result = rdb_file_handle.eof();
        assert!(result.is_ok());
    }

    fn encoded(entry: &Entry) -> Vec<u8> {
        let mut out = Vec::new();
        entry.encode(&mut out).unwrap();
        out
    }

    #[test]
    fn test_encode_entry_without_expiry() {
        // from the stage text: 00 06 "foobar" 06 "bazqux"
        let entry = Entry::new(Bytes::from_static(b"foobar"), Bytes::from_static(b"bazqux"));
        let mut expected = vec![0x00, 0x06];
        expected.extend_from_slice(b"foobar");
        expected.push(0x06);
        expected.extend_from_slice(b"bazqux");
        assert_eq!(encoded(&entry), expected);
    }

    #[test]
    fn test_encode_entry_with_millis_expiry() {
        // from the stage text: FC 15 72 E7 07 8F 01 00 00 | 00 | 03 "foo" | 03 "bar"
        let ttl = Ttl {
            unit: TtlUnit::MILLIS,
            expiry: UNIX_EPOCH + Duration::from_millis(1713824559637),
        };
        let entry = Entry::rdb_with_ttl(
            Bytes::from_static(b"foo").into(),
            Bytes::from_static(b"bar").into(),
            Some(ttl),
        );
        assert_eq!(
            encoded(&entry),
            vec![
                0xFC, 0x15, 0x72, 0xE7, 0x07, 0x8F, 0x01, 0x00, 0x00, // expiry
                0x00, // string
                0x03, b'f', b'o', b'o', // key
                0x03, b'b', b'a', b'r', // value
            ]
        );
    }

    #[test]
    fn test_encode_entry_with_secs_expiry() {
        // from the stage text: FD 52 ED 2A 66 | 00 | 03 "baz" | 03 "qux"
        let ttl = Ttl {
            unit: TtlUnit::SEC,
            expiry: UNIX_EPOCH + Duration::from_secs(1714089298),
        };
        let entry = Entry::rdb_with_ttl(
            Bytes::from_static(b"baz").into(),
            Bytes::from_static(b"qux").into(),
            Some(ttl),
        );
        assert_eq!(
            encoded(&entry),
            vec![
                0xFD, 0x52, 0xED, 0x2A, 0x66, // expiry
                0x00, // string
                0x03, b'b', b'a', b'z', // key
                0x03, b'q', b'u', b'x', // value
            ]
        );
    }

    #[test]
    fn test_write_size_matches_the_decoder_examples() {
        let size = |len| {
            let mut out = Vec::new();
            write_size(&mut out, len).unwrap();
            out
        };
        assert_eq!(size(10), vec![0x0A]); //                    6-bit
        assert_eq!(size(700), vec![0x42, 0xBC]); //             14-bit
        assert_eq!(size(17000), vec![0x80, 0x00, 0x00, 0x42, 0x68]); // 32-bit
        assert_eq!(size(63), vec![0x3F]); //                    largest 6-bit
        assert_eq!(size(64), vec![0x40, 0x40]); //              smallest 14-bit
    }

    fn to_bytes(f: impl FnOnce(&mut Vec<u8>) -> io::Result<()>) -> Vec<u8> {
        let mut out = Vec::new();
        f(&mut out).unwrap();
        out
    }

    fn ttl_millis(ms: u64) -> Option<Ttl> {
        Some(Ttl {
            unit: TtlUnit::MILLIS,
            expiry: UNIX_EPOCH + Duration::from_millis(ms),
        })
    }

    fn ttl_secs(s: u64) -> Option<Ttl> {
        Some(Ttl {
            unit: TtlUnit::SEC,
            expiry: UNIX_EPOCH + Duration::from_secs(s),
        })
    }

    #[test]
    fn test_encode_header() {
        let header = RdbHeader {
            version: Bytes::from_static(b"0011"),
        };
        assert_eq!(to_bytes(|w| header.encode(w)), b"REDIS0011");
    }

    #[test]
    fn test_encode_header_rejects_bad_version_length() {
        let header = RdbHeader {
            version: Bytes::from_static(b"11"),
        };
        assert!(header.encode(&mut Vec::new()).is_err());
    }

    #[test]
    fn test_encode_metadata_one_fa_per_attribute() {
        let metadata = RdbMetadata::with_rdb_entries(vec![
            Entry::new(
                Bytes::from_static(b"redis-ver"),
                Bytes::from_static(b"6.0.16"),
            ),
            Entry::new(Bytes::from_static(b"redis-bits"), Bytes::from_static(b"64")),
        ]);
        let mut expected = vec![0xFA, 0x09];
        expected.extend_from_slice(b"redis-ver");
        expected.push(0x06);
        expected.extend_from_slice(b"6.0.16");
        expected.extend_from_slice(&[0xFA, 0x0A]);
        expected.extend_from_slice(b"redis-bits");
        expected.push(0x02);
        expected.extend_from_slice(b"64");
        assert_eq!(to_bytes(|w| metadata.encode(w)), expected);
    }

    #[test]
    fn test_encode_database_subsection_matches_stage_example() {
        // The full database example from the stage description, byte for byte.
        let mut subsection = RdbDataSubsection::new();
        subsection.entries = vec![
            Entry::new(Bytes::from_static(b"foobar"), Bytes::from_static(b"bazqux")),
            Entry::rdb_with_ttl(
                Bytes::from_static(b"foo").into(),
                Bytes::from_static(b"bar").into(),
                ttl_millis(1713824559637),
            ),
            Entry::rdb_with_ttl(
                Bytes::from_static(b"baz").into(),
                Bytes::from_static(b"qux").into(),
                ttl_secs(1714089298),
            ),
        ];
        let expected = vec![
            0xFE, 0x00, 0xFB, 0x03, 0x02, 0x00, 0x06, 0x66, 0x6F, 0x6F, 0x62, 0x61, 0x72, 0x06,
            0x62, 0x61, 0x7A, 0x71, 0x75, 0x78, 0xFC, 0x15, 0x72, 0xE7, 0x07, 0x8F, 0x01, 0x00,
            0x00, 0x00, 0x03, 0x66, 0x6F, 0x6F, 0x03, 0x62, 0x61, 0x72, 0xFD, 0x52, 0xED, 0x2A,
            0x66, 0x00, 0x03, 0x62, 0x61, 0x7A, 0x03, 0x71, 0x75, 0x78,
        ];
        assert_eq!(to_bytes(|w| subsection.encode(w)), expected);
    }

    #[test]
    fn test_encode_eof() {
        let eof = RdbEof { crc_checksum: 0 };
        assert_eq!(
            to_bytes(|w| eof.encode(w)),
            vec![0xFF, 0, 0, 0, 0, 0, 0, 0, 0]
        );
    }

    #[test]
    fn test_encode_whole_empty_file() {
        // header + no metadata + no databases + EOF: the smallest valid RDB file
        let rdb = Rdb {
            state: RdbState::Done,
            header: RdbHeader {
                version: Bytes::from_static(b"0011"),
            },
            metadata: RdbMetadata::new(),
            data: RdbData::new(),
            eof: RdbEof { crc_checksum: 0 },
        };
        let mut expected = b"REDIS0011".to_vec();
        expected.extend_from_slice(&[0xFF, 0, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(to_bytes(|w| rdb.encode(w)), expected);
    }

    #[test]
    fn test_copy_bit_from_msb_offset() {
        assert_eq!(2, copy_last_n_bits(42, 2));
        assert_eq!(2, copy_last_n_bits(42, 3));
        assert_eq!(10, copy_last_n_bits(42, 4));
        assert_eq!(2, copy_last_n_bits(66, 6));
    }
}
