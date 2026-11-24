use crate::db::StorageError::Unimplemented;
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

#[derive(Clone)]
pub struct Db {
    inner: Arc<Mutex<HashMap<Vec<u8>, Vec<u8>>>>,
}

#[derive(Debug)]
pub enum StorageError {
    OutOfMemory,
    Unimplemented,
}
impl Db {
    pub fn new() -> Db {
        Db {
            inner: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn set(&self, key: Vec<u8>, value: Vec<u8>) -> Result<Option<Vec<u8>>, StorageError> {
        return Ok(self.inner.lock().unwrap().insert(key, value));
    }

    // we could do C++ style pass in a value as reference and copy it there as well
    //Hidden alloc perhaps
    pub fn get(&self, key: &Vec<u8>) -> Result<Option<Vec<u8>>, StorageError> {
        return Ok(self.inner.lock().unwrap().get(key).cloned());
    }
}
