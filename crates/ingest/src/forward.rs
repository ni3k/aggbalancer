//! The real HTTP forwarder used by a node that is not the shard owner.

use aggbalancer_core::{StreamName, TenantId};
use async_trait::async_trait;
use reqwest::Url;
use serde::Deserialize;

use crate::error::{DEFAULT_RETRY_AFTER_SECS, IngestError};
use crate::http::FORWARDED_HEADER;
use crate::sink::{Forwarded, Forwarder};

/// Forwards batches to the owner over HTTP.
#[derive(Clone, Debug)]
pub struct ReqwestForwarder {
    client: reqwest::Client,
}

impl Default for ReqwestForwarder {
    fn default() -> Self {
        Self::new()
    }
}

impl ReqwestForwarder {
    /// Create a forwarder with a default client.
    pub fn new() -> Self {
        Self {
            client: reqwest::Client::new(),
        }
    }

    /// Create a forwarder from an existing client (for timeouts, proxies and
    /// tests).
    pub fn with_client(client: reqwest::Client) -> Self {
        Self { client }
    }

    /// Borrow the underlying client.
    pub fn client(&self) -> &reqwest::Client {
        &self.client
    }
}

#[derive(Debug, Default, Deserialize)]
struct OwnerResponse {
    #[serde(default)]
    accepted: u64,
    #[serde(default)]
    duplicate: u64,
}

#[async_trait]
impl Forwarder for ReqwestForwarder {
    async fn forward(
        &self,
        address: &str,
        tenant: &TenantId,
        stream: &StreamName,
        body: &[u8],
    ) -> Result<Forwarded, IngestError> {
        let url = endpoint(address, tenant, stream)?;
        let response = self
            .client
            .post(url)
            .header(FORWARDED_HEADER, "1")
            .header(reqwest::header::CONTENT_TYPE, "application/x-ndjson")
            .header(reqwest::header::ACCEPT, "application/json")
            .body(body.to_vec())
            .send()
            .await
            .map_err(|error| IngestError::ForwardUnavailable {
                message: error.to_string(),
                retry_after_secs: DEFAULT_RETRY_AFTER_SECS,
            })?;

        let status = response.status().as_u16();
        let bytes = response
            .bytes()
            .await
            .map_err(|error| IngestError::ForwardUnavailable {
                message: format!("reading owner response: {error}"),
                retry_after_secs: DEFAULT_RETRY_AFTER_SECS,
            })?;
        let counts = serde_json::from_slice::<OwnerResponse>(&bytes).unwrap_or_default();

        Ok(Forwarded::new(
            status,
            counts.accepted,
            counts.duplicate,
            bytes.to_vec(),
        ))
    }
}

fn endpoint(address: &str, tenant: &TenantId, stream: &StreamName) -> Result<Url, IngestError> {
    let address = address.trim();
    if address.is_empty() {
        return Err(IngestError::ForwardUnavailable {
            message: "owner has an empty address".to_owned(),
            retry_after_secs: DEFAULT_RETRY_AFTER_SECS,
        });
    }

    let lower = address.to_ascii_lowercase();
    let normalized = if lower.starts_with("http://") || lower.starts_with("https://") {
        address.to_owned()
    } else {
        format!("http://{address}")
    };

    let mut url = Url::parse(&normalized).map_err(|error| IngestError::ForwardUnavailable {
        message: format!("invalid owner address {address:?}: {error}"),
        retry_after_secs: DEFAULT_RETRY_AFTER_SECS,
    })?;
    {
        let mut segments =
            url.path_segments_mut()
                .map_err(|_| IngestError::ForwardUnavailable {
                    message: format!("owner address {address:?} cannot be a base URL"),
                    retry_after_secs: DEFAULT_RETRY_AFTER_SECS,
                })?;
        segments.pop_if_empty();
        segments.push("ingest");
        segments.push(tenant.as_ref());
        segments.push(stream.as_ref());
    }
    Ok(url)
}
