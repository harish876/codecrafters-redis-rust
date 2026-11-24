use crate::db::StorageError::Unimplemented;
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

#[derive(Clone)]
pub struct Db {
    inner: Arc<Mutex<HashMap<Vec<u8>, Entry>>>,
}

#[derive(Debug)]
pub enum StorageError {
    OutOfMemory,
    Unimplemented,
}

#[derive(Clone)]
pub struct Entry {
    data: Vec<u8>,
    expires_at: Option<Instant>,
}

impl Entry {
    pub fn new(data: Vec<u8>) -> Entry {
        Entry {
            data,
            expires_at: None,
        }
    }
    pub fn with_expiry(data: Vec<u8>, expires_at: Instant) -> Entry {
        Entry {
            data,
            expires_at: Some(expires_at),
        }
    }
    pub fn get(&self) -> Vec<u8> {
        return self.data.clone();
    }
}

impl Db {
    pub fn new() -> Db {
        Db {
            inner: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn set(&self, key: Vec<u8>, value: Entry) -> Result<Option<Entry>, StorageError> {
        return Ok(self.inner.lock().unwrap().insert(key, value));
    }

    pub fn get(&self, key: &Vec<u8>) -> Result<Option<Entry>, StorageError> {
        match self.inner.lock().unwrap().get(key).cloned() {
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
