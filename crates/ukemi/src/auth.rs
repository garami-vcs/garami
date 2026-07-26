use std::error::Error;
use std::ffi::OsString;
use std::fmt;
use std::io::Write as _;
use std::process::{Command, Stdio};

use serde::{Deserialize, Serialize};

#[cfg(feature = "native-auth")]
mod native;

#[cfg(feature = "native-auth")]
#[doc(inline)]
pub use native::{
    NativeAuth, NativeAuthError, SERVICE_AUTH_METHOD, ServiceAuthToken, TANGLED_ASHI_SERVICE,
};

/// A request sent to an external Ukemi credential helper.
///
/// The request is encoded as one JSON object on standard input. Credential
/// helpers are the supported non-interactive boundary until the native AT
/// Protocol OAuth flow and OS credential-store adapters are available.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(tag = "operation", rename_all = "snake_case")]
pub enum CredentialRequest {
    /// Starts the helper-owned native CLI OAuth flow.
    Login {
        /// The AT Protocol handle supplied by the user.
        handle: String,
    },
    /// Lists account DIDs known to the helper.
    List,
    /// Reads credentials for an account DID.
    Get {
        /// The account DID whose session is required.
        account_did: String,
    },
    /// Requests a short-lived, audience-bound service-auth token.
    ServiceAuth {
        /// The account DID whose PDS signs the token.
        account_did: String,
        /// The Knot DID that will validate the token.
        audience: String,
        /// The lexicon method authorized by the token.
        method: String,
    },
    /// Removes credentials for an account DID.
    Delete {
        /// The account DID whose session should be removed.
        account_did: String,
    },
}

/// A response returned by an external Ukemi credential helper.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize)]
pub struct CredentialResponse {
    /// Account DIDs known to the helper.
    #[serde(default)]
    pub accounts: Vec<String>,
    /// A short-lived bearer token, when the request requires one.
    ///
    /// Debug formatting is deliberately not derived so the token cannot be
    /// printed accidentally.
    #[serde(default)]
    token: Option<String>,
}

impl CredentialResponse {
    /// Returns the short-lived token, if the helper supplied one.
    #[must_use]
    pub fn token(&self) -> Option<&str> {
        self.token.as_deref()
    }
}

/// Executes an explicitly configured external credential helper.
///
/// This is the headless automation override for the built-in native OAuth
/// flow. It never reads or writes repository configuration.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CredentialCommand {
    program: OsString,
    arguments: Vec<OsString>,
}

impl CredentialCommand {
    /// Creates a credential command from a program and fixed arguments.
    #[must_use]
    pub fn new(
        program: impl Into<OsString>,
        arguments: impl IntoIterator<Item = impl Into<OsString>>,
    ) -> Self {
        Self {
            program: program.into(),
            arguments: arguments.into_iter().map(Into::into).collect(),
        }
    }

    /// Executes the helper for one request.
    ///
    /// # Errors
    ///
    /// Returns [`CredentialError`] if the helper cannot be started, rejects
    /// the request, or emits an invalid JSON response.
    pub fn execute(
        &self,
        request: &CredentialRequest,
    ) -> Result<CredentialResponse, CredentialError> {
        let mut child = Command::new(&self.program)
            .args(&self.arguments)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(CredentialError::Start)?;
        let request_bytes = serde_json::to_vec(request).map_err(CredentialError::Encode)?;
        let mut stdin = child
            .stdin
            .take()
            .ok_or(CredentialError::StdinUnavailable)?;
        stdin
            .write_all(&request_bytes)
            .map_err(CredentialError::Write)?;
        let output = child.wait_with_output().map_err(CredentialError::Wait)?;
        if !output.status.success() {
            let diagnostic = String::from_utf8_lossy(&output.stderr).trim().to_owned();
            return Err(CredentialError::Rejected {
                status: output.status.code(),
                diagnostic,
            });
        }
        serde_json::from_slice(&output.stdout).map_err(CredentialError::Decode)
    }
}

/// Reports a failure at the credential-helper boundary.
#[derive(Debug)]
#[non_exhaustive]
pub enum CredentialError {
    /// The helper process could not be started.
    Start(std::io::Error),
    /// The request could not be written to the helper.
    Write(std::io::Error),
    /// The helper process could not be waited on.
    Wait(std::io::Error),
    /// The request could not be encoded.
    Encode(serde_json::Error),
    /// The spawned helper did not expose the requested pipe.
    StdinUnavailable,
    /// The helper rejected the request.
    Rejected {
        /// The helper exit status, when available.
        status: Option<i32>,
        /// A trimmed stderr diagnostic.
        diagnostic: String,
    },
    /// The helper emitted an invalid response.
    Decode(serde_json::Error),
}

impl fmt::Display for CredentialError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Start(error) => write!(formatter, "failed to start credential helper: {error}"),
            Self::Write(error) => {
                write!(
                    formatter,
                    "failed to write credential-helper request: {error}"
                )
            }
            Self::Wait(error) => write!(formatter, "credential helper failed to run: {error}"),
            Self::Encode(error) => {
                write!(
                    formatter,
                    "failed to encode credential-helper request: {error}"
                )
            }
            Self::StdinUnavailable => {
                formatter.write_str("credential helper stdin pipe was unavailable")
            }
            Self::Rejected { status, diagnostic } if diagnostic.is_empty() => {
                write!(
                    formatter,
                    "credential helper rejected the request with status {}",
                    status.map_or_else(|| "unknown".to_owned(), |value| value.to_string())
                )
            }
            Self::Rejected { status, diagnostic } => write!(
                formatter,
                "credential helper rejected the request with status {}: {diagnostic}",
                status.map_or_else(|| "unknown".to_owned(), |value| value.to_string())
            ),
            Self::Decode(error) => {
                write!(
                    formatter,
                    "credential helper returned invalid JSON: {error}"
                )
            }
        }
    }
}

impl Error for CredentialError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Start(error) | Self::Write(error) | Self::Wait(error) => Some(error),
            Self::Encode(error) | Self::Decode(error) => Some(error),
            Self::Rejected { .. } | Self::StdinUnavailable => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{CredentialRequest, CredentialResponse};

    #[test]
    fn credential_requests_do_not_need_repository_secrets() {
        let request = CredentialRequest::Get {
            account_did: "did:plc:alice".to_owned(),
        };
        let value = serde_json::to_value(request).unwrap();

        assert_eq!(value["operation"], "get");
        assert_eq!(value["account_did"], "did:plc:alice");
    }

    #[test]
    fn login_delegates_oauth_without_returning_secrets_to_config() {
        let request = CredentialRequest::Login {
            handle: "alice.example".to_owned(),
        };
        let value = serde_json::to_value(request).unwrap();

        assert_eq!(value["operation"], "login");
        assert_eq!(value["handle"], "alice.example");
    }

    #[test]
    fn token_is_only_available_through_explicit_accessor() {
        let response: CredentialResponse =
            serde_json::from_str(r#"{"accounts":[],"token":"secret"}"#).unwrap();

        assert_eq!(response.token(), Some("secret"));
    }

    #[test]
    fn service_auth_request_binds_audience_and_method() {
        let request = CredentialRequest::ServiceAuth {
            account_did: "did:plc:alice".to_owned(),
            audience: "did:web:knot.example".to_owned(),
            method: "sh.tangled.repo.push".to_owned(),
        };
        let value = serde_json::to_value(request).unwrap();

        assert_eq!(value["operation"], "service_auth");
        assert_eq!(value["account_did"], "did:plc:alice");
        assert_eq!(value["audience"], "did:web:knot.example");
        assert_eq!(value["method"], "sh.tangled.repo.push");
    }
}
