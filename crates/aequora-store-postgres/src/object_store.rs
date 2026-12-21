//! Bounded PostgreSQL artifact-object adapter. Use a dedicated artifact database and namespace.
use aequora_adapter_sdk::{
    AdapterError, AdapterErrorKind, Digest,
    object::{ObjectMetadata, ObjectStore},
};
use async_trait::async_trait;
use sqlx::PgPool;

/// Physical storage for immutable archive and protected diagnostic objects. The caller's
/// governing retention provider authorizes deletion. Application and journal writes never
/// pass through this adapter.
pub struct PostgresObjectStore {
    pool: PgPool,
    namespace: String,
    max_object_bytes: usize,
    max_range_bytes: usize,
}

impl PostgresObjectStore {
    /// Installs the standalone artifact schema. It is independent of authority migrations.
    ///
    /// # Errors
    /// Returns an adapter error if the artifact database cannot commit the installation.
    pub async fn install(pool: &PgPool) -> Result<(), AdapterError> {
        let mut tx = pool.begin().await.map_err(|error| db_error(&error))?;
        sqlx::query(
            "SELECT pg_advisory_xact_lock(hashtextextended('aequora-object-storage-v1',0))",
        )
        .execute(&mut *tx)
        .await
        .map_err(|error| db_error(&error))?;
        sqlx::query("CREATE TABLE IF NOT EXISTS aequora_artifact_objects(namespace text NOT NULL CHECK(octet_length(namespace) BETWEEN 1 AND 256),object_key text COLLATE \"C\" NOT NULL CHECK(octet_length(object_key) BETWEEN 1 AND 1024),bytes bytea NOT NULL,digest bytea NOT NULL CHECK(octet_length(digest)=32),PRIMARY KEY(namespace,object_key))").execute(&mut *tx).await.map_err(|error| db_error(&error))?;
        tx.commit().await.map_err(|error| db_error(&error))
    }
    /// Opens one explicit namespace with configured object and range limits.
    ///
    /// # Errors
    /// Rejects invalid namespace or SQL byte-range bounds.
    pub fn new(
        pool: PgPool,
        namespace: String,
        max_object_bytes: usize,
        max_range_bytes: usize,
    ) -> Result<Self, AdapterError> {
        if namespace.trim().is_empty()
            || namespace.len() > 256
            || namespace.contains('\0')
            || max_object_bytes == 0
            || max_object_bytes > i32::MAX as usize - 1
            || max_range_bytes == 0
            || max_range_bytes > max_object_bytes
        {
            return Err(AdapterError::invalid_configuration(
                "invalid artifact namespace or byte limits",
            ));
        }
        Ok(Self {
            pool,
            namespace,
            max_object_bytes,
            max_range_bytes,
        })
    }
    fn key(key: &str) -> Result<(), AdapterError> {
        if key.is_empty() || key.len() > 1024 || key.contains('\0') {
            return Err(AdapterError::new(
                AdapterErrorKind::Validation,
                "invalid artifact key",
            ));
        }
        Ok(())
    }
}

fn db_error(error: &sqlx::Error) -> AdapterError {
    let kind = match error {
        sqlx::Error::Database(database) if database.code().as_deref() == Some("53100") => {
            AdapterErrorKind::DiskFull
        }
        sqlx::Error::Database(database) if database.code().as_deref() == Some("25006") => {
            AdapterErrorKind::ReadOnly
        }
        _ => AdapterErrorKind::Storage,
    };
    AdapterError::new(kind, "artifact database operation failed")
}
#[async_trait]
impl ObjectStore for PostgresObjectStore {
    async fn put_immutable(
        &self,
        key: &str,
        bytes: &[u8],
        digest: Digest,
    ) -> Result<(), AdapterError> {
        Self::key(key)?;
        if bytes.len() > self.max_object_bytes {
            return Err(AdapterError::new(
                AdapterErrorKind::Backpressure,
                "artifact exceeds configured bound",
            ));
        }
        if *blake3::hash(bytes).as_bytes() != digest {
            return Err(AdapterError::new(
                AdapterErrorKind::Corruption,
                "artifact digest mismatch",
            ));
        }
        let mut tx = self.pool.begin().await.map_err(|error| db_error(&error))?;
        let changed = sqlx::query(
            "INSERT INTO aequora_artifact_objects VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING",
        )
        .bind(&self.namespace)
        .bind(key)
        .bind(bytes)
        .bind(digest.as_slice())
        .execute(&mut *tx)
        .await
        .map_err(|error| db_error(&error))?;
        if changed.rows_affected() == 0 {
            let exact:Option<bool>=sqlx::query_scalar("SELECT bytes=$3 AND digest=$4 FROM aequora_artifact_objects WHERE namespace=$1 AND object_key=$2 FOR SHARE").bind(&self.namespace).bind(key).bind(bytes).bind(digest.as_slice()).fetch_optional(&mut *tx).await.map_err(|error| db_error(&error))?;
            if exact != Some(true) {
                return Err(AdapterError::new(
                    AdapterErrorKind::Conflict,
                    "immutable artifact already exists with different content",
                ));
            }
        }
        tx.commit().await.map_err(|error| db_error(&error))
    }
    async fn get_range(
        &self,
        key: &str,
        offset: u64,
        length: usize,
    ) -> Result<Vec<u8>, AdapterError> {
        Self::key(key)?;
        let end = offset
            .checked_add(
                u64::try_from(length)
                    .map_err(|_| AdapterError::invalid_configuration("invalid range length"))?,
            )
            .ok_or_else(|| AdapterError::invalid_configuration("range overflow"))?;
        if length > self.max_range_bytes || end > self.max_object_bytes as u64 {
            return Err(AdapterError::new(
                AdapterErrorKind::Backpressure,
                "artifact range exceeds configured bound",
            ));
        }
        let start = i32::try_from(offset + 1)
            .map_err(|_| AdapterError::invalid_configuration("invalid range offset"))?;
        let length = i32::try_from(length)
            .map_err(|_| AdapterError::invalid_configuration("invalid range length"))?;
        let bytes:Option<Vec<u8>>=sqlx::query_scalar("SELECT substring(bytes FROM $3 FOR $4) FROM aequora_artifact_objects WHERE namespace=$1 AND object_key=$2 AND octet_length(bytes)>=$5").bind(&self.namespace).bind(key).bind(start).bind(length).bind(i32::try_from(end).map_err(|_|AdapterError::invalid_configuration("invalid range end"))?).fetch_optional(&self.pool).await.map_err(|error| db_error(&error))?;
        bytes.ok_or_else(|| {
            AdapterError::new(
                AdapterErrorKind::Unavailable,
                "artifact or exact range unavailable",
            )
        })
    }
    async fn head(&self, key: &str) -> Result<Option<ObjectMetadata>, AdapterError> {
        Self::key(key)?;
        let row:Option<(i32,Vec<u8>)>=sqlx::query_as("SELECT octet_length(bytes),digest FROM aequora_artifact_objects WHERE namespace=$1 AND object_key=$2").bind(&self.namespace).bind(key).fetch_optional(&self.pool).await.map_err(|error| db_error(&error))?;
        row.map(|(size, digest)| {
            let bytes = u64::try_from(size).map_err(|_| {
                AdapterError::new(AdapterErrorKind::Corruption, "invalid artifact size")
            })?;
            if bytes > self.max_object_bytes as u64 {
                return Err(AdapterError::new(
                    AdapterErrorKind::Backpressure,
                    "artifact exceeds configured bound",
                ));
            }
            Ok(ObjectMetadata {
                bytes,
                digest: digest.try_into().map_err(|_| {
                    AdapterError::new(AdapterErrorKind::Corruption, "invalid artifact digest")
                })?,
            })
        })
        .transpose()
    }
    async fn delete(&self, key: &str) -> Result<(), AdapterError> {
        Self::key(key)?;
        sqlx::query("DELETE FROM aequora_artifact_objects WHERE namespace=$1 AND object_key=$2")
            .bind(&self.namespace)
            .bind(key)
            .execute(&self.pool)
            .await
            .map_err(|error| db_error(&error))?;
        Ok(())
    }
    async fn list_prefix(&self, prefix: &str, limit: usize) -> Result<Vec<String>, AdapterError> {
        Self::key(prefix)?;
        if limit == 0 || limit > 1024 {
            return Err(AdapterError::new(
                AdapterErrorKind::Backpressure,
                "artifact list exceeds configured bound",
            ));
        }
        sqlx::query_scalar("SELECT object_key FROM aequora_artifact_objects WHERE namespace=$1 AND starts_with(object_key,$2) ORDER BY object_key LIMIT $3").bind(&self.namespace).bind(prefix).bind(i64::try_from(limit).map_err(|_|AdapterError::invalid_configuration("invalid list limit"))?).fetch_all(&self.pool).await.map_err(|error| db_error(&error))
    }
}
