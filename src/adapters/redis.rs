use async_trait::async_trait;
use redis::AsyncCommands;
use crate::port::Cache;
use std::sync::Arc;
use tokio::sync::RwLock;

#[derive(Clone, Copy)]
pub enum RedisMode {
    Cache { ttl_secs: u64 },
    Storage,
}

pub struct RedisAdapter {
    client: redis::Client,
    mode: RedisMode,
    conn: Arc<RwLock<Option<redis::aio::MultiplexedConnection>>>,
}

impl RedisAdapter {
    pub fn new(url: &str, mode: RedisMode) -> anyhow::Result<Self> {
        Ok(Self { 
            client: redis::Client::open(url)?, 
            mode,
            conn: Arc::new(RwLock::new(None)),
        })
    }
    
    async fn conn(&self) -> anyhow::Result<redis::aio::MultiplexedConnection> {
        // Пытаемся переиспользовать существующее соединение
        {
            let conn_guard = self.conn.read().await;
            if let Some(conn) = conn_guard.as_ref() {
                return Ok(conn.clone());
            }
        }
        
        // Создаём новое соединение и кэшируем его
        let new_conn = self.client.get_multiplexed_async_connection().await?;
        let mut conn_guard = self.conn.write().await;
        *conn_guard = Some(new_conn.clone());
        Ok(new_conn)
    }
}

#[async_trait]
impl Cache for RedisAdapter {
    async fn get(&self, key: &str) -> anyhow::Result<Option<String>> {
        let mut c = self.conn().await?;
        let result: Option<String> = c.get(key).await?;
        Ok(result)
    }
    
    async fn set(&self, key: &str, v: &str, ttl: Option<u64>) -> anyhow::Result<()> {
        let mut c = self.conn().await?;
        match (self.mode, ttl) {
            (RedisMode::Cache { ttl_secs }, _) | (_, Some(ttl_secs)) => {
                let _: () = c.set_ex(key, v, ttl_secs).await?;
            }
            (RedisMode::Storage, None) => {
                let _: () = c.set(key, v).await?;
            }
        }
        Ok(())
    }
    
    async fn del(&self, key: &str) -> anyhow::Result<()> {
        let mut c = self.conn().await?;
        let _: () = c.del(key).await?;
        Ok(())
    }
    
    async fn ping(&self) -> anyhow::Result<()> {
        let mut c = self.conn().await?;
        let _: String = redis::cmd("PING").query_async(&mut c).await?;
        Ok(())
    }
}