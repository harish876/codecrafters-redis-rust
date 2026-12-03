use crate::db::StorageError::Unimplemented;
use bytes::Bytes;
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

#[derive(Clone)]
pub struct Db {
    inner: Arc<Mutex<HashMap<Bytes, Entry>>>,
}

#[derive(Debug)]
pub enum StorageError {
    OutOfMemory,
    Unimplemented,
}

#[derive(Clone)]
pub struct Entry {
    data: Bytes,
    expires_at: Option<Instant>,
}

impl Entry {
    pub fn new(data: impl Into<Bytes>) -> Entry {
        Entry {
            data: data.into(),
            expires_at: None,
        }
    }
    pub fn with_expiry(data: impl Into<Bytes>, expires_at: Instant) -> Entry {
        Entry {
            data: data.into(),
            expires_at: Some(expires_at),
        }
    }
    pub fn get(&self) -> impl Into<Bytes> {
        return self.data.clone();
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
                if let Some(expires_at) = value.expires_at {
                    if Instant::now() > expires_at {
                        return Ok(None);
                    }
                }
                Ok(Some(value))
            }
            None => Ok(None),
        }
    }
}
