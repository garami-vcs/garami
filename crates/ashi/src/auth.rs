use async_trait::async_trait;
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use std::net::IpAddr;
use std::time::Duration;
use thiserror::Error;

const KNOT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const KNOT_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Authorizes an authenticated push without trusting client-supplied actor data.
#[async_trait]
pub trait PushAuthorizer: Send + Sync + 'static {
    /// Returns the actor DID established by the Knot authorization service.
    ///
    /// # Errors
    ///
    /// Returns [`AuthorizationError`] when the token is absent, invalid, expired, replayed, scoped
    /// to the wrong method or audience, or the actor lacks current repository permission.
    async fn authorize(
        &self,
        bearer_token: &str,
        repository_id: &str,
    ) -> Result<String, AuthorizationError>;

    /// Rechecks current repository permission for an already authenticated actor.
    ///
    /// This uses Knot's private loopback authorization boundary and does not replay the one-use
    /// actor service-auth token.
    async fn revalidate(
        &self,
        actor_did: &str,
        repository_id: &str,
    ) -> Result<(), AuthorizationError>;
}

/// Delegates push authorization to Tangled Knot's loopback endpoint.
#[derive(Clone, Debug)]
pub struct KnotAuthorizer {
    endpoint: reqwest::Url,
    permission_endpoint: reqwest::Url,
    client: reqwest::Client,
}

impl KnotAuthorizer {
    /// Creates an authorizer for a loopback Knot endpoint.
    ///
    /// # Errors
    ///
    /// Returns [`AuthorizationError::InvalidEndpoint`] unless `endpoint` is an HTTP URL whose
    /// host is an explicit loopback IP address. Hostnames such as `localhost` are deliberately
    /// rejected so a resolver cannot redirect bearer tokens off-host.
    pub fn new(endpoint: &str) -> Result<Self, AuthorizationError> {
        let endpoint = reqwest::Url::parse(endpoint).map_err(|source| {
            AuthorizationError::InvalidEndpoint {
                message: source.to_string(),
            }
        })?;
        if !matches!(endpoint.scheme(), "http" | "https") {
            return Err(AuthorizationError::InvalidEndpoint {
                message: "authorization endpoint must use HTTP or HTTPS".to_owned(),
            });
        }
        let is_loopback = endpoint
            .host_str()
            .and_then(|host| host.trim_matches(['[', ']']).parse::<IpAddr>().ok())
            .is_some_and(|address| address.is_loopback());
        if !is_loopback {
            return Err(AuthorizationError::InvalidEndpoint {
                message: "authorization endpoint must use an explicit loopback IP address"
                    .to_owned(),
            });
        }

        let permission_endpoint = endpoint.join("/push-allowed").map_err(|source| {
            AuthorizationError::InvalidEndpoint {
                message: format!("failed to derive permission endpoint: {source}"),
            }
        })?;
        Ok(Self {
            endpoint,
            permission_endpoint,
            client: reqwest::Client::builder()
                .connect_timeout(KNOT_CONNECT_TIMEOUT)
                .timeout(KNOT_REQUEST_TIMEOUT)
                .build()
                .map_err(|source| AuthorizationError::InvalidEndpoint {
                    message: format!("failed to configure authorization client: {source}"),
                })?,
        })
    }
}

#[async_trait]
impl PushAuthorizer for KnotAuthorizer {
    async fn authorize(
        &self,
        bearer_token: &str,
        repository_id: &str,
    ) -> Result<String, AuthorizationError> {
        if bearer_token.is_empty() {
            return Err(AuthorizationError::MissingBearerToken);
        }

        let response = self
            .client
            .post(self.endpoint.clone())
            .bearer_auth(bearer_token)
            .json(&AuthorizationRequest { repository_id })
            .send()
            .await
            .map_err(|source| AuthorizationError::Unavailable {
                message: source.to_string(),
            })?;

        if response.status() == StatusCode::UNAUTHORIZED
            || response.status() == StatusCode::FORBIDDEN
        {
            return Err(AuthorizationError::Denied);
        }
        let response = response
            .error_for_status()
            .map_err(|source| AuthorizationError::Unavailable {
                message: source.to_string(),
            })?
            .json::<AuthorizationResponse>()
            .await
            .map_err(|source| AuthorizationError::InvalidResponse {
                message: source.to_string(),
            })?;
        if !response.actor_did.starts_with("did:") {
            return Err(AuthorizationError::InvalidResponse {
                message: "Knot response did not contain an actor DID".to_owned(),
            });
        }
        Ok(response.actor_did)
    }

    async fn revalidate(
        &self,
        actor_did: &str,
        repository_id: &str,
    ) -> Result<(), AuthorizationError> {
        let response = self
            .client
            .get(self.permission_endpoint.clone())
            .query(&[("user", actor_did), ("repo", repository_id)])
            .send()
            .await
            .map_err(|source| AuthorizationError::Unavailable {
                message: source.to_string(),
            })?;
        if response.status() == StatusCode::UNAUTHORIZED
            || response.status() == StatusCode::FORBIDDEN
        {
            return Err(AuthorizationError::Denied);
        }
        response
            .error_for_status()
            .map_err(|source| AuthorizationError::Unavailable {
                message: source.to_string(),
            })?;
        Ok(())
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct AuthorizationRequest<'a> {
    repository_id: &'a str,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AuthorizationResponse {
    actor_did: String,
}

/// A push authentication or authorization failure.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum AuthorizationError {
    /// The request omitted its bearer token.
    #[error("push requires a bearer token")]
    MissingBearerToken,
    /// The configured authorization destination could leak bearer tokens off-host.
    #[error("Knot authorization endpoint is invalid: {message}")]
    InvalidEndpoint {
        /// Endpoint validation detail.
        message: String,
    },
    /// Knot rejected the token or current repository permission.
    #[error("push is not authorized")]
    Denied,
    /// Knot could not be reached.
    #[error("Knot authorization service is unavailable: {message}")]
    Unavailable {
        /// Safe connection or response detail.
        message: String,
    },
    /// Knot returned a malformed success response.
    #[error("Knot authorization response is invalid: {message}")]
    InvalidResponse {
        /// Response validation detail.
        message: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_explicit_loopback_endpoints() {
        KnotAuthorizer::new("http://127.0.0.1:8080/ashi/authorize").expect("IPv4 loopback is safe");
        KnotAuthorizer::new("http://[::1]:8080/ashi/authorize").expect("IPv6 loopback is safe");
    }

    #[test]
    fn rejects_public_and_dns_endpoints() {
        for endpoint in [
            "https://knot.example/ashi/authorize",
            "http://192.0.2.1/ashi/authorize",
            "http://localhost/ashi/authorize",
        ] {
            let error = KnotAuthorizer::new(endpoint).expect_err("endpoint must be rejected");
            assert!(matches!(error, AuthorizationError::InvalidEndpoint { .. }));
        }
    }
}
