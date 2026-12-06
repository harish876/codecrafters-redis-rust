use crate::db::StorageError::Unimplemented;
use crate::rdb;
use crate::rdb::LengthEncoded as OtherLengthEncoded;
use bytes::Bytes;
use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt::{Debug, Display, Formatter};
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Clone)]
pub struct Db {
    inner: Arc<Mutex<HashMap<Bytes, Entry>>>,
}

#[derive(Debug)]
pub enum StorageError {
    OutOfMemory,
    Unimplemented,
}

#[derive(Clone, Debug)]
pub struct Entry {
    pub key: Bytes,
    pub value: Bytes,
    pub ttl: Option<Ttl>,
}

#[derive(Clone, Debug)]
pub enum TtlUnit {
    SEC,
    MILLIS,
}
#[derive(Clone, Debug)]
pub struct Ttl {
    pub unit: TtlUnit,
    pub expiry: SystemTime,
}

impl Ttl {
    pub fn new(ttl: Duration, unit: TtlUnit) -> Self {
        let expiry = SystemTime::now() + ttl;
        Self { expiry, unit }
    }

    pub fn is_expired(&self) -> bool {
        self.expiry <= SystemTime::now()
    }
}

pub struct LengthEncoded {
    pub inner: Bytes,
    pub size: usize,
}
impl Display for LengthEncoded {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", self.inner)
    }
}
impl Debug for LengthEncoded {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", self.inner)
    }
}

impl Into<LengthEncoded> for Bytes {
    fn into(self) -> LengthEncoded {
        return LengthEncoded {
            inner: self.slice(..),
            size: self.len(),
        };
    }
}

impl Entry {
    pub fn new(key: impl Into<Bytes>, data: impl Into<Bytes>) -> Entry {
        Entry {
            key: key.into(),
            value: data.into(),
            ttl: None,
        }
    }
    pub fn with_ttl(key: impl Into<Bytes>, data: impl Into<Bytes>, ttl: Option<Ttl>) -> Entry {
        Entry {
            key: key.into(),
            value: data.into(),
            ttl,
        }
    }
    pub fn get(&self) -> impl Into<Bytes> {
        return self.value.clone();
    }

    pub fn is_expired(&self) -> bool {
        match &self.ttl {
            Some(e) => e.is_expired(),
            None => false,
        }
    }

    pub fn rdb_new(name: LengthEncoded, value: LengthEncoded) -> Self {
        Entry {
            key: name.inner,
            value: value.inner,
            ttl: None,
        }
    }

    pub fn rdb_with_ttl(name: LengthEncoded, value: LengthEncoded, ttl: Option<Ttl>) -> Self {
        Entry {
            key: name.inner,
            value: value.inner,
            ttl,
        }
    }

    /// Write this entry in RDB format:
    /// [FD <u32 LE secs> | FC <u64 LE millis>]  00  <key>  <value>
    pub fn encode<W: std::io::Write>(&self, w: &mut W) -> io::Result<()> {
        // 1. Optional expiry, as an absolute Unix timestamp in the entry's original unit.
        if let Some(ttl) = &self.ttl {
            let since_epoch = ttl.expiry.duration_since(UNIX_EPOCH).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "expiry is before the Unix epoch",
                )
            })?;
            match ttl.unit {
                TtlUnit::SEC => {
                    // FD: 4-byte little-endian seconds
                    let secs = u32::try_from(since_epoch.as_secs()).map_err(|_| {
                        io::Error::new(
                            io::ErrorKind::InvalidData,
                            "expiry does not fit in u32 seconds",
                        )
                    })?;
                    w.write_all(&[0xFD])?;
                    w.write_all(&secs.to_le_bytes())?;
                }
                TtlUnit::MILLIS => {
                    // FC: 8-byte little-endian milliseconds
                    let millis = u64::try_from(since_epoch.as_millis()).map_err(|_| {
                        io::Error::new(
                            io::ErrorKind::InvalidData,
                            "expiry does not fit in u64 millis",
                        )
                    })?;
                    w.write_all(&[0xFC])?;
                    w.write_all(&millis.to_le_bytes())?;
                }
            }
        }

        // 2. Value type: 0 = string.
        w.write_all(&[0x00])?;

        // 3. Key and value, both string encoded.
        rdb::write_string(w, &self.key)?;
        rdb::write_string(w, &self.value)
    }
}

impl Db {
    pub fn new() -> Db {
        Db {
            inner: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn set(&self, key: impl Into<Bytes>, value: Entry) -> Result<Option<Entry>, StorageError> {
        return Ok(self.inner.lock().unwrap().insert(key.into(), value));
    }

    pub fn get(&self, key: impl Into<Bytes>) -> Result<Option<Entry>, StorageError> {
        match self.inner.lock().unwrap().get(&key.into()).cloned() {
            Some(value) => {
                if value.is_expired() {
                    return Ok(None);
                }
                Ok(Some(value))
            }
            None => Ok(None),
        }
    }

    /// Every key that hasn't expired.
    pub fn keys(&self) -> Vec<Bytes> {
        self.inner
            .lock()
            .unwrap()
            .iter()
            .filter(|(_k, e)| !e.is_expired())
            .map(|(k, _e)| k.clone())
            .collect()
    }

    pub fn snapshot(&self) -> HashMap<Bytes, Entry> {
        return self
            .inner
            .lock()
            .unwrap() //TODO: to be able to propagate a lock not accquired error
            .iter()
            .filter(|(_k, e)| !e.is_expired())
            .map(|(k, e)| (k.clone(), e.clone()))
            .collect();
    }
}
