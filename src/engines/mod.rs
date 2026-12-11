use crate::Result;
pub mod kv_store_engine;
pub mod sled_engine;

pub trait KvsEngine: Clone + Send + 'static {
    fn get(&self, key: String) -> impl Future<Output = Result<Option<String>>> + Send;

    fn set(&self, key: String, value: String) -> impl Future<Output = Result<()>> + Send;

    fn remove(&self, key: String) -> impl Future<Output = Result<()>> + Send;
}
