use crate::error::Error;
use fjall::{Database, Slice, UserKey};
use std::{fmt::Debug, sync::RwLock};

use serde::{Deserialize, Serialize};
use std::sync::Arc;

pub struct Store {
    inner: Arc<Inner>,
}

struct Inner {
    path_str: String,
    db: Database,
    filter: FilterWrapper,
    keyspace: fjall::Keyspace,
}

#[derive(Clone)]
struct FilterWrapper {
    filter: Arc<RwLock<ofilter::Stream<UserKey>>>,
}

impl FilterWrapper {
    fn new(filter: ofilter::Stream<UserKey>) -> Self {
        Self {
            filter: Arc::new(RwLock::new(filter)),
        }
    }

    fn check(&self, key: &fjall::UserKey) -> bool {
        self.filter.read().unwrap().check(key)
    }

    fn set(&self, key: &fjall::UserKey) {
        self.filter.write().unwrap().set(key);
    }
}

//Manually implement Serialize and Deserialize for FilterWrapper to workaround Arc and RwLock
// not being trivially serializable.
impl Serialize for FilterWrapper {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.filter.read().unwrap().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for FilterWrapper {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let filter = ofilter::Stream::<UserKey>::deserialize(deserializer)?;
        Ok(Self::new(filter))
    }
}

struct FilterFactory {
    filter: FilterWrapper,
}

impl fjall::compaction::filter::Factory for FilterFactory {
    fn make_filter(
        &self,
        _ctx: &fjall::compaction::filter::Context,
    ) -> Box<dyn fjall::compaction::filter::CompactionFilter> {
        Box::new(self.filter.clone())
    }

    fn name(&self) -> &str {
        "ofilter Bloom Filter"
    }
}

impl fjall::compaction::filter::CompactionFilter for FilterWrapper {
    fn filter_item(
        &mut self,
        item: fjall::compaction::filter::ItemAccessor<'_>,
        _ctx: &fjall::compaction::filter::Context,
    ) -> Result<fjall::compaction::filter::Verdict, fjall::LsmError> {
        match self.check(item.key()) {
            true => Ok(fjall::compaction::filter::Verdict::Keep),
            false => Ok(fjall::compaction::filter::Verdict::Remove),
        }
    }
}

impl Debug for Inner {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "path_str: {:?}", self.path_str,)
    }
}

impl Store {
    pub fn open(path: &str, capacity: usize) -> Result<Self, Error> {
        Self::_open(path, capacity, false)
    }

    pub fn open_temporary(path: &str, capacity: usize) -> Result<Self, Error> {
        Self::_open(path, capacity, true)
    }

    fn _open(path: &str, capacity: usize, temporary: bool) -> Result<Self, Error> {
        let db = Database::builder(path)
            .temporary(temporary)
            .with_compaction_filter_factories(Arc::new(move |_keyspace| {
                Some(Arc::new(FilterFactory {
                    filter: FilterWrapper::new(ofilter::Stream::new(capacity)),
                }))
            }))
            .open()?;

        let options = fjall::KeyspaceCreateOptions::default().max_memtable_size(8_000_000);

        let keyspace = db.keyspace("items", || options)?;
        let filter =
            Self::load_filter(&db).unwrap_or(FilterWrapper::new(ofilter::Stream::new(capacity)));

        let inner = Inner {
            path_str: path.to_string(),
            db,
            filter,
            keyspace,
        };
        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    pub fn get<T: ?Sized>(&self, key: &T) -> Option<Slice>
    where
        fjall::Slice: for<'a> From<&'a T>,
    {
        let k = Slice::from(key);
        self.inner.filter.set(&k);
        self.inner.keyspace.get(&k).unwrap_or(None)
    }

    pub fn set<K: ?Sized, V: ?Sized>(&self, key: &K, value: &V)
    where
        fjall::Slice: for<'a> From<&'a K>,
        fjall::Slice: for<'a> From<&'a V>,
    {
        let k = Slice::from(key);
        self.inner.filter.set(&k);
        let _ = self.inner.keyspace.insert(k, Slice::from(value));
    }

    pub fn get_db_disk_space(&self) -> usize {
        self.inner.db.disk_space().unwrap() as usize
    }

    fn store_filter(&self) {
        let filter = &self.inner.filter;
        let serialized = postcard::to_stdvec(filter);

        if let Ok(bytes) = serialized {
            _ = self
                .inner
                .db
                .keyspace("config", fjall::KeyspaceCreateOptions::default)
                .unwrap()
                .insert("filter", bytes.as_slice());
        }
    }

    fn load_filter(db: &Database) -> Option<FilterWrapper> {
        let filter_str = db
            .keyspace("config", fjall::KeyspaceCreateOptions::default)
            .unwrap()
            .get("filter")
            .unwrap_or(None);

        if let Some(s) = filter_str {
            postcard::from_bytes(&s).ok()
        } else {
            None
        }
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        //TODO: Don't store the filter if the store is temporary
        self.store_filter();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tinyrand::{Rand, Seeded};

    #[test]
    fn stresstest() {
        let t0_open = std::time::Instant::now();
        let path = std::env::temp_dir().join("cachetest_stresstest");
        std::fs::create_dir_all(&path).unwrap();

        {
            let store = Store::open_temporary(&path.to_string_lossy(), 100).unwrap();

            let t1_open = std::time::Instant::now();
            println!("Time to open store: {:?}", t1_open - t0_open);

            let keyspace = &store.inner.keyspace;

            // let payload: std::vec::Vec<u8> = Vec::with_capacity(1024 * 1024);
            // rand::thread_rng().fill(payload.as_slice());
            let mut rng = tinyrand::Wyrand::seed(0u64);

            let n: u64 = 10_000;

            let t0_insert = std::time::Instant::now();

            let payload = std::iter::repeat_with(|| rng.next_u16() as u8)
                .take(64 * 1024)
                .collect::<Vec<u8>>();

            for i in 0..n {
                let key = i.to_le_bytes();
                let value = &payload;
                keyspace.insert(&key, value).unwrap();

                if i % 1_000 == 0 {
                    println!("Inserted {} items", i);
                    println!("Approximate length: {}", keyspace.approximate_len());
                    println!("Approximate size: {}", keyspace.disk_space());
                }
            }

            let t1_insert = std::time::Instant::now();
            println!("Time to insert {} items: {:?}", n, t1_insert - t0_insert);

            println!("Inserted {} items", n);
            println!("Approximate length: {}", keyspace.approximate_len());
            println!("Approximate size: {}", keyspace.disk_space());
        }
        println!("Done");
    }

    #[test]
    fn set_and_get() {
        let path = std::env::temp_dir().join("cachetest_set_and_get");
        std::fs::create_dir_all(&path).unwrap();
        let db = Store::open_temporary(&path.to_string_lossy(), 10).unwrap();
        db.set(&vec![1, 2, 3], &vec![4, 5, 6]);
        let value = db.get(&vec![1, 2, 3]);
        assert_eq!(value, Some(vec![4, 5, 6].into()));
    }

    #[test]
    fn example() {
        let path = std::env::temp_dir().join("cachetest_example");
        std::fs::create_dir_all(&path).unwrap();

        // Create a database
        let db = Store::open_temporary(&path.to_string_lossy(), 10).unwrap();

        // Store an item
        db.set("item1", &vec![1, 2, 3]);

        // Load the item
        let value = db.get("item1");

        assert_eq!(value, Some(vec![1, 2, 3].into()));
    }

    #[test]
    fn db_persistence() {
        let path = std::env::temp_dir().join("cachetest_db_persistence");
        std::fs::create_dir_all(&path).unwrap();
        {
            let db = Store::open(&path.to_string_lossy(), 10).unwrap();
            db.set(&vec![1, 2, 3], &vec![4, 5, 6]);
            let value = db.get(&vec![1, 2, 3]);
            assert_eq!(value, Some(vec![4, 5, 6].into()));
        }

        {
            let db = Store::open(&path.to_string_lossy(), 10).unwrap();
            let value = db.get(&vec![1, 2, 3]);
            assert_eq!(value, Some(vec![4, 5, 6].into()));
        }
        std::fs::remove_dir_all(&path).unwrap();
    }

    #[test]
    fn filter_persistence() {
        let path = std::env::temp_dir().join("cachetest_filter_persistence");
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        {
            let db = Store::open(&path.to_string_lossy(), 10).unwrap();
            db.set(&vec![1, 2, 3], &vec![4, 5, 6]);
            assert!(db.inner.filter.check(&vec![1, 2, 3].into()));
        }

        {
            let db = Store::open(&path.to_string_lossy(), 10).unwrap();
            assert!(db.inner.filter.check(&vec![1, 2, 3].into()));
            assert_ne!(db.inner.filter.check(&vec![3, 2, 1].into()), true);
        }
        std::fs::remove_dir_all(&path).unwrap();
    }
}
