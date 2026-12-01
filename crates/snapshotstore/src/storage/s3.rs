//! Amazon S3 general-purpose bucket adapter using conditional PutObject.

use async_trait::async_trait;
use bytes::Bytes;
use object_store::aws::{AmazonS3, AmazonS3Builder, S3ConditionalPut};
use object_store::list::{PaginatedListOptions, PaginatedListStore};
use object_store::path::Path;
use object_store::{Error, ObjectStore, ObjectStoreExt, PutMode, RetryConfig, UpdateVersion};

use super::{ObjectKey, Storage, StorageError, StorageOperation, StoredObject, VersionToken};

/// Table storage rooted at a nonempty prefix in an Amazon S3 general-purpose bucket.
///
/// The caller supplies the bucket, region, credentials and network settings.
/// The credentials need object read/write permissions and permission to list
/// within the table prefix, to distinguish missing objects from denied reads.
#[derive(Debug)]
pub struct S3Storage {
    client: AmazonS3,
    prefix: ObjectKey,
}

impl S3Storage {
    /// Builds a client with ETag-based conditional writes and no client retries.
    ///
    /// This avoids hiding an ambiguous write behind a later precondition
    /// failure. The table layer reconciles unknown outcomes and bounds retries.
    pub fn new(builder: AmazonS3Builder, prefix: ObjectKey) -> Result<Self, Error> {
        let client = builder
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .with_retry(RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .build()?;
        Ok(Self { client, prefix })
    }

    fn path(&self, key: &ObjectKey, operation: StorageOperation) -> Result<Path, StorageError> {
        let path = format!("{}/{key}", self.prefix);
        if path.len() > 1024 {
            return Err(StorageError::InvalidResponse {
                operation,
                message: "S3 object key exceeds 1024 bytes including the table prefix".into(),
            });
        }
        Path::parse(path).map_err(|_| StorageError::InvalidResponse {
            operation,
            message: "table object key is not a valid S3 path".into(),
        })
    }

    async fn put(
        &self,
        key: &ObjectKey,
        bytes: Bytes,
        mode: PutMode,
        operation: StorageOperation,
    ) -> Result<VersionToken, StorageError> {
        let path = self.path(key, operation)?;
        let result = self.client.put_opts(&path, bytes.into(), mode.into()).await;
        match result {
            Ok(result) => token(result.e_tag).ok_or_else(|| StorageError::UnknownWriteOutcome {
                operation,
                key: key.clone(),
                message: "S3 accepted the PUT without returning an ETag".into(),
            }),
            Err(Error::AlreadyExists { .. } | Error::Precondition { .. })
                if operation == StorageOperation::ReplaceIfTokenMatches =>
            {
                Err(StorageError::PreconditionFailed { key: key.clone() })
            }
            Err(Error::AlreadyExists { .. } | Error::Precondition { .. }) => {
                Err(StorageError::AlreadyExists { key: key.clone() })
            }
            Err(Error::PermissionDenied { .. } | Error::Unauthenticated { .. }) => {
                Err(unavailable(
                    operation,
                    "S3 rejected the write credentials or permissions",
                ))
            }
            Err(_) => Err(StorageError::UnknownWriteOutcome {
                operation,
                key: key.clone(),
                message: "S3 conditional write outcome could not be established".into(),
            }),
        }
    }

    async fn read_denial(&self, path: &Path, key: &ObjectKey) -> StorageError {
        // Without bucket-wide listing permission S3 can also report a missing
        // key as 403. Ask only for this key's exact prefix. General-purpose
        // buckets return lexicographic order, so an exact match comes first.
        let denied = unavailable(
            StorageOperation::GetWithToken,
            "S3 denied the read and absence was not established",
        );
        let result = self
            .client
            .list_paginated(
                Some(path.as_ref()),
                PaginatedListOptions {
                    max_keys: Some(1),
                    ..Default::default()
                },
            )
            .await;
        match result {
            Ok(page) => match page.result.objects.first() {
                Some(first) if first.location.as_ref().starts_with(path.as_ref()) => {
                    if first.location == *path {
                        denied
                    } else {
                        StorageError::NotFound { key: key.clone() }
                    }
                }
                None if page.page_token.is_none() => StorageError::NotFound { key: key.clone() },
                _ => denied,
            },
            Err(_) => denied,
        }
    }
}

fn token(etag: Option<String>) -> Option<VersionToken> {
    VersionToken::from_opaque(etag?).ok()
}

fn unavailable(operation: StorageOperation, message: &str) -> StorageError {
    StorageError::Unavailable {
        operation,
        message: message.to_owned(),
    }
}

#[async_trait]
impl Storage for S3Storage {
    async fn get_with_token(&self, key: &ObjectKey) -> Result<StoredObject, StorageError> {
        let operation = StorageOperation::GetWithToken;
        let path = self.path(key, operation)?;
        let result = match self.client.get(&path).await {
            Ok(result) => result,
            Err(Error::NotFound { .. }) => return Err(StorageError::NotFound { key: key.clone() }),
            Err(Error::PermissionDenied { .. }) => return Err(self.read_denial(&path, key).await),
            Err(_) => return Err(unavailable(operation, "S3 read failed")),
        };
        let version =
            token(result.meta.e_tag.clone()).ok_or_else(|| StorageError::InvalidResponse {
                operation,
                message: "S3 returned no usable read ETag".into(),
            })?;
        let bytes = result
            .bytes()
            .await
            .map_err(|_| unavailable(operation, "S3 response body could not be read"))?;
        Ok(StoredObject { bytes, version })
    }

    async fn put_immutable(
        &self,
        key: &ObjectKey,
        bytes: Bytes,
    ) -> Result<VersionToken, StorageError> {
        self.put(key, bytes, PutMode::Create, StorageOperation::PutImmutable)
            .await
    }

    async fn create_if_absent(
        &self,
        key: &ObjectKey,
        bytes: Bytes,
    ) -> Result<VersionToken, StorageError> {
        self.put(
            key,
            bytes,
            PutMode::Create,
            StorageOperation::CreateIfAbsent,
        )
        .await
    }

    async fn replace_if_token_matches(
        &self,
        key: &ObjectKey,
        expected: &VersionToken,
        bytes: Bytes,
    ) -> Result<VersionToken, StorageError> {
        self.put(
            key,
            bytes,
            PutMode::Update(UpdateVersion {
                e_tag: Some(expected.as_opaque().to_owned()),
                version: None,
            }),
            StorageOperation::ReplaceIfTokenMatches,
        )
        .await
    }
}
