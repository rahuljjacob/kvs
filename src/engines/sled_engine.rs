pub use crate::shared::Result;
use crate::{engines::KvsEngine, thread_pool::ThreadPool};
use sled::Db;
use std::path::PathBuf;
use tokio::sync::oneshot;

#[derive(Clone)]
pub struct SledKvsEngine<P: ThreadPool> {
    db: Db,
    pool: P,
}

impl<P: ThreadPool> KvsEngine for SledKvsEngine<P> {
    fn get(&self, key: String) -> impl Future<Output = Result<Option<String>>> + Send {
        self.on_pool(move |s| s.sync_get(key))
    }

    fn set(&self, key: String, value: String) -> impl Future<Output = Result<()>> + Send {
        self.on_pool(move |s| s.sync_set(key, value))
    }

    fn remove(&self, key: String) -> impl Future<Output = Result<()>> + Send {
        self.on_pool(move |s| s.sync_remove(key))
    }
}

impl<P: ThreadPool> SledKvsEngine<P> {
    fn on_pool<T, F>(&self, job: F) -> impl Future<Output = Result<T>> + Send
    where
        T: Send + 'static,
        F: FnOnce(SledKvsEngine<P>) -> Result<T> + Send + 'static,
    {
        let (tx, rx) = oneshot::channel();
        let store = self.clone();
        self.pool.spawn(move || {
            let _ = tx.send(job(store));
        });
        async move {
            rx.await
                .map_err(|_| failure::format_err!("Threadpool job panicked"))?
        }
    }

    fn sync_get(&self, key: String) -> Result<Option<String>> {
        let result = self.db.get(key)?;
        match result {
            Some(value) => Ok(Some(String::from_utf8(value.to_vec())?)),
            None => Ok(None),
        }
    }

    fn sync_set(&self, key: String, value: String) -> Result<()> {
        self.db.insert(key, value.as_bytes())?;
        self.db.flush()?;
        Ok(())
    }

    fn sync_remove(&self, key: String) -> Result<()> {
        let result = self.db.remove(key)?;
        self.db.flush()?;
        match result {
            Some(_) => Ok(()),
            None => return Err(failure::format_err!("Key not found")),
        }
    }

    pub fn open(path: impl Into<PathBuf>, threads: u32) -> Result<SledKvsEngine<P>> {
        let path: PathBuf = path.into();
        let db = sled::open(path)?;
        Ok(SledKvsEngine {
            db,
            pool: P::new(threads)?,
        })
    }
}
