use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use tokio::fs::{self, File};
use tokio::io::AsyncWriteExt;
use tracing::{debug, warn};

use crate::store::Store;

/// Aggregate Prometheus counters for the Remote Build Cache.
#[derive(Debug, Default)]
pub struct CacheMetrics {
    pub hits: AtomicU64,
    pub misses: AtomicU64,
    pub puts: AtomicU64,
    pub bytes_served: AtomicU64,
    pub bytes_stored: AtomicU64,
}

/// Per-tenant HTTP Remote Build Cache backed by disk files and a SQLite LRU index.
pub struct CacheStore {
    root: PathBuf,
    max_bytes_per_tenant: u64,
    store: Arc<Store>,
    pub metrics: CacheMetrics,
}

impl CacheStore {
    pub fn new(root: PathBuf, max_bytes_per_tenant: u64, store: Arc<Store>) -> Result<Self> {
        std::fs::create_dir_all(&root)
            .with_context(|| format!("failed to create cache dir {}", root.display()))?;
        Ok(Self {
            root,
            max_bytes_per_tenant,
            store,
            metrics: CacheMetrics::default(),
        })
    }

    pub fn validate_key(key: &str) -> bool {
        !key.is_empty()
            && key.len() <= 128
            && !key.starts_with('.')
            && !key.contains("..")
            && key
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.')
    }

    fn tenant_dir(&self, tenant: &str) -> PathBuf {
        self.root.join(tenant)
    }

    fn entry_path(&self, tenant: &str, key: &str) -> PathBuf {
        let prefix = if key.len() >= 2 { &key[..2] } else { key };
        self.tenant_dir(tenant).join(prefix).join(key)
    }

    /// Check existence and size of a cache entry without streaming its contents.
    pub async fn head(&self, tenant: &str, key: &str) -> Result<Option<u64>> {
        if !Self::validate_key(key) {
            return Ok(None);
        }
        let path = self.entry_path(tenant, key);
        match fs::metadata(&path).await {
            Ok(meta) if meta.is_file() => Ok(Some(meta.len())),
            _ => Ok(None),
        }
    }

    /// Open a cache entry for streaming read and update its LRU timestamp.
    pub async fn get(&self, tenant: &str, key: &str) -> Result<Option<(u64, File)>> {
        if !Self::validate_key(key) {
            self.metrics.misses.fetch_add(1, Ordering::Relaxed);
            return Ok(None);
        }
        let path = self.entry_path(tenant, key);
        match File::open(&path).await {
            Ok(file) => {
                let len = file.metadata().await.map(|m| m.len()).unwrap_or(0);
                let _ = self.store.cache_touch(tenant, key, now_epoch());
                self.metrics.hits.fetch_add(1, Ordering::Relaxed);
                self.metrics.bytes_served.fetch_add(len, Ordering::Relaxed);
                debug!(tenant, key, size = len, "cache hit");
                Ok(Some((len, file)))
            }
            Err(_) => {
                self.metrics.misses.fetch_add(1, Ordering::Relaxed);
                Ok(None)
            }
        }
    }

    /// Stream an incoming cache artifact to disk atomically, index it in SQLite,
    /// and evict least recently used entries for this tenant if over quota.
    pub async fn put_stream<S, E>(&self, tenant: &str, key: &str, mut stream: S) -> Result<u64>
    where
        S: Stream<Item = Result<Bytes, E>> + Unpin,
        E: std::fmt::Display,
    {
        if !Self::validate_key(key) {
            anyhow::bail!("invalid cache key");
        }
        let tenant_dir = self.tenant_dir(tenant);
        fs::create_dir_all(&tenant_dir).await?;

        let tmp_path = tenant_dir.join(format!(".tmp-{}", uuid::Uuid::new_v4()));
        let mut tmp_file = File::create(&tmp_path)
            .await
            .with_context(|| format!("failed to create temp cache file {}", tmp_path.display()))?;

        let mut written: u64 = 0;
        while let Some(chunk) = stream.next().await {
            match chunk {
                Ok(bytes) => {
                    tmp_file.write_all(&bytes).await?;
                    written = written.saturating_add(bytes.len() as u64);
                }
                Err(err) => {
                    drop(tmp_file);
                    let _ = fs::remove_file(&tmp_path).await;
                    anyhow::bail!("cache upload stream error: {err}");
                }
            }
        }
        tmp_file.flush().await?;
        drop(tmp_file);

        let dest = self.entry_path(tenant, key);
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent).await?;
        }
        if let Err(err) = fs::rename(&tmp_path, &dest).await {
            let _ = fs::remove_file(&tmp_path).await;
            return Err(err.into());
        }

        let evicted = self.store.cache_upsert_and_evict(
            tenant,
            key,
            written,
            now_epoch(),
            self.max_bytes_per_tenant,
        )?;
        for old_key in evicted {
            let old_path = self.entry_path(tenant, &old_key);
            if let Err(err) = fs::remove_file(&old_path).await {
                warn!(tenant, key = %old_key, error = %err, "failed to remove evicted cache file");
            }
        }

        self.metrics.puts.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .bytes_stored
            .fetch_add(written, Ordering::Relaxed);
        debug!(tenant, key, size = written, "cache stored");
        Ok(written)
    }

    pub fn root(&self) -> &Path {
        &self.root
    }
}

fn now_epoch() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn cache_put_get_tenant_isolation_and_lru_eviction() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open_in_memory().unwrap());
        // Quota: 15 bytes per tenant.
        let cache = CacheStore::new(tmp.path().join("cache"), 15, Arc::clone(&store)).unwrap();

        assert!(!CacheStore::validate_key("../secret"));
        assert!(!CacheStore::validate_key(".hidden"));
        assert!(CacheStore::validate_key("abcdef0123456789"));

        // Put k1 (6 bytes) and k2 (6 bytes) for alice.
        let s1 = futures_util::stream::iter(vec![Ok::<_, std::io::Error>(Bytes::from("aaaaaa"))]);
        cache.put_stream("alice", "k1_entry", s1).await.unwrap();
        let s2 = futures_util::stream::iter(vec![Ok::<_, std::io::Error>(Bytes::from("bbbbbb"))]);
        cache.put_stream("alice", "k2_entry", s2).await.unwrap();

        // Bob cannot see Alice's entry.
        assert!(cache.get("bob", "k1_entry").await.unwrap().is_none());

        // Touch k1 with a newer timestamp so k2 is the LRU victim.
        store
            .cache_touch("alice", "k1_entry", now_epoch() + 10)
            .unwrap();

        // Put k3 (6 bytes) -> total 18 > 15 -> evicts k2 (LRU)!
        let s3 = futures_util::stream::iter(vec![Ok::<_, std::io::Error>(Bytes::from("cccccc"))]);
        cache.put_stream("alice", "k3_entry", s3).await.unwrap();

        assert!(cache.head("alice", "k2_entry").await.unwrap().is_none());
        let (len, mut file) = cache.get("alice", "k1_entry").await.unwrap().unwrap();
        assert_eq!(len, 6);
        let mut buf = String::new();
        file.read_to_string(&mut buf).await.unwrap();
        assert_eq!(buf, "aaaaaa");

        assert!(cache.head("alice", "k3_entry").await.unwrap().is_some());
    }
}
