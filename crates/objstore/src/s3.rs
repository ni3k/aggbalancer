//! S3 / MinIO adapter, enabled with the non-default `s3` feature.
//!
//! Conditional writes use S3's native conditional `PUT`:
//!
//! * [`ObjectStore::put_if_absent`] sends `If-None-Match: *`.
//! * [`ObjectStore::put_if_match`] sends `If-Match: <etag>`.
//!
//! A `412 Precondition Failed` (and, for `If-Match`, a missing key) is mapped
//! to [`PutOutcome::PreconditionFailed`]. Other service errors become
//! [`StoreError::Other`], transport failures are not retried here.
//!
//! ETags are normalised by removing S3's quotes in metadata and re-quoted
//! before being sent in `If-Match`.
//!
//! The adapter supports AWS and S3-compatible servers such as MinIO through
//! [`S3Config::with_endpoint`] and [`S3Config::with_force_path_style`].

use aggbalancer_core::object_store::StoreResult;
use aggbalancer_core::{Object, ObjectMeta, ObjectStore, PutOutcome, StoreError};
use async_trait::async_trait;
use aws_sdk_s3::Client;
use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::primitives::ByteStream;

/// Configuration for [`S3Store`].
pub struct S3Config {
    bucket: String,
    region: String,
    endpoint: Option<String>,
    credentials: Option<StaticCredentials>,
    force_path_style: bool,
}

struct StaticCredentials {
    access_key_id: String,
    secret_access_key: String,
    session_token: Option<String>,
}

impl S3Config {
    /// Creates a configuration for `bucket` in `region`.
    ///
    /// Without [`Self::with_credentials`] the AWS default credential chain is
    /// used (environment, profile, instance role, and so on).
    #[must_use]
    pub fn new(bucket: impl Into<String>, region: impl Into<String>) -> Self {
        Self {
            bucket: bucket.into(),
            region: region.into(),
            endpoint: None,
            credentials: None,
            force_path_style: false,
        }
    }

    /// Sets a custom endpoint, for example a MinIO server.
    #[must_use]
    pub fn with_endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.endpoint = Some(endpoint.into());
        self
    }

    /// Uses explicit static credentials instead of the default provider chain.
    #[must_use]
    pub fn with_credentials(
        mut self,
        access_key_id: impl Into<String>,
        secret_access_key: impl Into<String>,
    ) -> Self {
        self.credentials = Some(StaticCredentials {
            access_key_id: access_key_id.into(),
            secret_access_key: secret_access_key.into(),
            session_token: None,
        });
        self
    }

    /// Adds a session token to the static credentials.
    #[must_use]
    pub fn with_session_token(mut self, session_token: impl Into<String>) -> Self {
        if let Some(credentials) = &mut self.credentials {
            credentials.session_token = Some(session_token.into());
        }
        self
    }

    /// Uses path-style URLs. MinIO normally needs this; AWS supports both,
    /// though virtual-hosted style is preferred there.
    #[must_use]
    pub fn with_force_path_style(mut self, force_path_style: bool) -> Self {
        self.force_path_style = force_path_style;
        self
    }
}

/// An [`ObjectStore`] backed by S3 or an S3-compatible service.
#[derive(Clone)]
pub struct S3Store {
    client: Client,
    bucket: String,
}

impl S3Store {
    /// Builds a client and returns a store.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::Other`] if the bucket name is empty. Client
    /// construction itself is lazy; authentication and endpoint errors surface
    /// on the first operation.
    pub async fn connect(config: S3Config) -> StoreResult<Self> {
        if config.bucket.is_empty() {
            return Err(StoreError::Other("S3 bucket must not be empty".to_owned()));
        }

        let mut loader = aws_config::defaults(BehaviorVersion::latest())
            .region(Region::new(config.region.clone()));
        if let Some(credentials) = &config.credentials {
            loader = loader.credentials_provider(Credentials::new(
                credentials.access_key_id.clone(),
                credentials.secret_access_key.clone(),
                credentials.session_token.clone(),
                None,
                "aggbalancer-static",
            ));
        }
        let shared = loader.load().await;

        let mut builder = aws_sdk_s3::config::Builder::from(&shared)
            .behavior_version(BehaviorVersion::latest())
            .force_path_style(config.force_path_style);
        if let Some(endpoint) = &config.endpoint {
            builder = builder.endpoint_url(endpoint);
        }

        Ok(Self {
            client: Client::from_conf(builder.build()),
            bucket: config.bucket,
        })
    }

    /// Builds a store from an already configured client.
    #[must_use]
    pub fn from_client(client: Client, bucket: impl Into<String>) -> Self {
        Self {
            client,
            bucket: bucket.into(),
        }
    }

    /// Returns the bucket name.
    #[must_use]
    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    async fn head_exists(&self, key: &str) -> StoreResult<bool> {
        match self
            .client
            .head_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
        {
            Ok(_) => Ok(true),
            Err(error) if is_not_found(&error) => Ok(false),
            Err(error) => Err(map_error(error, key)),
        }
    }

    async fn put_inner(
        &self,
        key: &str,
        data: Vec<u8>,
        condition: PutCondition,
    ) -> StoreResult<PutOutcome> {
        if key.is_empty() {
            return Err(StoreError::Other("object key must not be empty".to_owned()));
        }
        let conditional = !matches!(condition, PutCondition::None);
        let size = u64::try_from(data.len())
            .map_err(|_| StoreError::Other("object is too large for u64".to_owned()))?;
        let content_length = i64::try_from(data.len())
            .map_err(|_| StoreError::Other("object is too large for S3".to_owned()))?;

        let mut request = self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(key)
            .body(ByteStream::from(data))
            .content_length(content_length);

        request = match condition {
            PutCondition::None => request,
            PutCondition::Absent => request.if_none_match("*"),
            PutCondition::Match(etag) => request.if_match(quote_etag(&etag)),
        };

        match request.send().await {
            Ok(output) => {
                let etag = output
                    .e_tag()
                    .map(normalize_etag)
                    .filter(|etag| !etag.is_empty())
                    .ok_or_else(|| {
                        StoreError::Other(format!("S3 PUT for {key} returned no ETag"))
                    })?;
                Ok(PutOutcome::Stored(ObjectMeta {
                    key: key.to_owned(),
                    size,
                    etag,
                }))
            }
            Err(error) => {
                if conditional && (is_precondition_failed(&error) || is_not_found(&error)) {
                    Ok(PutOutcome::PreconditionFailed)
                } else {
                    Err(map_error(error, key))
                }
            }
        }
    }
}

#[async_trait]
impl ObjectStore for S3Store {
    async fn get(&self, key: &str) -> StoreResult<Option<Object>> {
        match self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
        {
            Ok(output) => {
                let etag = output
                    .e_tag()
                    .map(normalize_etag)
                    .filter(|etag| !etag.is_empty())
                    .ok_or_else(|| {
                        StoreError::Other(format!("S3 GET for {key} returned no ETag"))
                    })?;
                let data = output
                    .body
                    .collect()
                    .await
                    .map_err(|error| StoreError::Io(error.to_string()))?
                    .into_bytes()
                    .to_vec();
                Ok(Some(Object {
                    meta: ObjectMeta {
                        key: key.to_owned(),
                        size: data.len() as u64,
                        etag,
                    },
                    data,
                }))
            }
            Err(error) if is_not_found(&error) => Ok(None),
            Err(error) => Err(map_error(error, key)),
        }
    }

    async fn get_range(&self, key: &str, start: u64, end: u64) -> StoreResult<Option<Vec<u8>>> {
        if start > end {
            return Err(StoreError::Other(format!(
                "invalid range for {key}: start {start} > end {end}"
            )));
        }
        if start == end {
            return Ok(if self.head_exists(key).await? {
                Some(Vec::new())
            } else {
                None
            });
        }

        // S3 ranges are inclusive.
        let end_inclusive = end - 1;
        match self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .range(format!("bytes={start}-{end_inclusive}"))
            .send()
            .await
        {
            Ok(output) => {
                let data = output
                    .body
                    .collect()
                    .await
                    .map_err(|error| StoreError::Io(error.to_string()))?
                    .into_bytes()
                    .to_vec();
                Ok(Some(data))
            }
            Err(error) if is_not_found(&error) => Ok(None),
            Err(error) if is_invalid_range(&error) => {
                // The start is at or beyond the object's end. The contract
                // asks for clamping, so return an empty slice if the object
                // exists at all.
                Ok(if self.head_exists(key).await? {
                    Some(Vec::new())
                } else {
                    None
                })
            }
            Err(error) => Err(map_error(error, key)),
        }
    }

    async fn put_if_absent(&self, key: &str, data: Vec<u8>) -> StoreResult<PutOutcome> {
        self.put_inner(key, data, PutCondition::Absent).await
    }

    async fn put_if_match(&self, key: &str, data: Vec<u8>, etag: &str) -> StoreResult<PutOutcome> {
        self.put_inner(key, data, PutCondition::Match(etag.to_owned()))
            .await
    }

    async fn put(&self, key: &str, data: Vec<u8>) -> StoreResult<ObjectMeta> {
        match self.put_inner(key, data, PutCondition::None).await? {
            PutOutcome::Stored(meta) => Ok(meta),
            PutOutcome::PreconditionFailed => Err(StoreError::Other(format!(
                "unconditional S3 PUT for {key} was rejected by a precondition"
            ))),
        }
    }

    async fn list(&self, prefix: &str) -> StoreResult<Vec<ObjectMeta>> {
        let mut metas = Vec::new();
        let mut continuation_token = None;

        loop {
            let mut request = self
                .client
                .list_objects_v2()
                .bucket(&self.bucket)
                .prefix(prefix);
            if let Some(token) = &continuation_token {
                request = request.continuation_token(token);
            }

            let output = request
                .send()
                .await
                .map_err(|error| map_error(error, prefix))?;
            for object in output.contents() {
                let Some(key) = object.key() else {
                    continue;
                };
                metas.push(ObjectMeta {
                    key: key.to_owned(),
                    size: object
                        .size()
                        .and_then(|size| u64::try_from(size).ok())
                        .unwrap_or(0),
                    etag: object.e_tag().map(normalize_etag).unwrap_or_default(),
                });
            }

            if output.is_truncated().unwrap_or(false) {
                continuation_token = output.next_continuation_token().map(str::to_owned);
                if continuation_token.is_none() {
                    return Err(StoreError::Other(
                        "S3 list response was truncated without a continuation token".to_owned(),
                    ));
                }
            } else {
                break;
            }
        }

        // S3 documents lexicographic order; sorting makes that guarantee
        // explicit and matches the other adapters.
        metas.sort_by(|left, right| left.key.cmp(&right.key));
        Ok(metas)
    }

    async fn delete(&self, key: &str) -> StoreResult<()> {
        match self
            .client
            .delete_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
        {
            Ok(_) => Ok(()),
            Err(error) if is_not_found(&error) => Ok(()),
            Err(error) => Err(map_error(error, key)),
        }
    }
}

enum PutCondition {
    None,
    Absent,
    Match(String),
}

fn normalize_etag(etag: &str) -> String {
    etag.trim().trim_matches('"').to_owned()
}

fn quote_etag(etag: &str) -> String {
    if etag.starts_with('"') && etag.ends_with('"') {
        etag.to_owned()
    } else {
        format!("\"{etag}\"")
    }
}

fn service_code<E, R>(error: &SdkError<E, R>) -> Option<&str>
where
    E: ProvideErrorMetadata,
{
    error
        .as_service_error()
        .and_then(|service_error| service_error.meta().code())
}

fn is_not_found<E, R>(error: &SdkError<E, R>) -> bool
where
    E: ProvideErrorMetadata,
{
    matches!(service_code(error), Some("NoSuchKey" | "NotFound"))
}

fn is_precondition_failed<E, R>(error: &SdkError<E, R>) -> bool
where
    E: ProvideErrorMetadata,
{
    matches!(
        service_code(error),
        Some("PreconditionFailed" | "ConditionalRequestConflict")
    )
}

fn is_invalid_range<E, R>(error: &SdkError<E, R>) -> bool
where
    E: ProvideErrorMetadata,
{
    matches!(service_code(error), Some("InvalidRange"))
}

fn map_error<E, R>(error: SdkError<E, R>, key: &str) -> StoreError
where
    E: ProvideErrorMetadata + std::fmt::Debug,
    R: std::fmt::Debug,
{
    match service_code(&error) {
        Some("NoSuchKey" | "NotFound") => StoreError::NotFound(key.to_owned()),
        Some("PreconditionFailed" | "ConditionalRequestConflict") => {
            StoreError::PreconditionFailed(key.to_owned())
        }
        _ => StoreError::Other(format!("S3 request for {key} failed: {error:?}")),
    }
}
