use std::env;
use std::ffi::OsString;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use thiserror::Error;

use crate::RepositoryLimits;

const DEFAULT_DATA_LISTEN: &str = "127.0.0.1:50051";
const DEFAULT_ADMIN_SOCKET: &str = "/run/ashi/admin.sock";
const DEFAULT_REPOSITORY_ROOT: &str = "/var/lib/ashi/repositories";
const DEFAULT_KNOT_AUTHORIZATION_URL: &str = "http://127.0.0.1:5444/ashi/authorize";
const DEFAULT_DRAIN_SECONDS: u64 = 30;
const DEFAULT_GC_GRACE_SECONDS: u64 = 24 * 60 * 60;

/// Validated process configuration for one Ashi instance.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ServerConfig {
    /// Loopback data-plane address reached through the host reverse proxy.
    pub data_listen: SocketAddr,
    /// Unix socket used by Knot and local operators.
    pub admin_socket: PathBuf,
    /// Parent directory containing repositories named by repository DID.
    pub repository_root: PathBuf,
    /// Explicit loopback Knot authorization endpoint.
    pub knot_authorization_url: String,
    /// Knot service DID used as the service-auth JWT audience.
    pub service_did: String,
    /// Data-plane resource limits.
    pub limits: RepositoryLimits,
    /// Maximum time allowed for in-flight requests to drain.
    pub drain_timeout: Duration,
    /// Minimum age of unreachable objects eligible for garbage collection.
    pub gc_grace: Duration,
}

impl ServerConfig {
    /// Reads only the local administration socket path used by operator commands.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] when `ASHI_ADMIN_SOCKET` is not absolute.
    pub fn admin_socket_from_env() -> Result<PathBuf, ConfigError> {
        let path = env::var_os("ASHI_ADMIN_SOCKET")
            .map_or_else(|| PathBuf::from(DEFAULT_ADMIN_SOCKET), PathBuf::from);
        require_absolute("ASHI_ADMIN_SOCKET", &path)?;
        Ok(path)
    }

    /// Reads and validates the Ashi process environment.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] when an environment value is not Unicode, cannot be parsed, or
    /// violates a process invariant.
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_lookup(|name| env::var_os(name))
    }

    fn from_lookup(mut lookup: impl FnMut(&str) -> Option<OsString>) -> Result<Self, ConfigError> {
        let data_listen: SocketAddr = value(&mut lookup, "ASHI_DATA_LISTEN", DEFAULT_DATA_LISTEN)?
            .parse()
            .map_err(|source| ConfigError::InvalidValue {
                name: "ASHI_DATA_LISTEN",
                message: format!("expected an IP socket address: {source}"),
            })?;
        if !data_listen.ip().is_loopback() {
            return Err(ConfigError::InvalidValue {
                name: "ASHI_DATA_LISTEN",
                message: "must use an explicit loopback IP; TLS terminates at the reverse proxy"
                    .to_owned(),
            });
        }

        let admin_socket = PathBuf::from(value(
            &mut lookup,
            "ASHI_ADMIN_SOCKET",
            DEFAULT_ADMIN_SOCKET,
        )?);
        require_absolute("ASHI_ADMIN_SOCKET", &admin_socket)?;

        let repository_root = PathBuf::from(value(
            &mut lookup,
            "ASHI_REPOSITORY_ROOT",
            DEFAULT_REPOSITORY_ROOT,
        )?);
        require_absolute("ASHI_REPOSITORY_ROOT", &repository_root)?;
        if admin_socket.starts_with(&repository_root) {
            return Err(ConfigError::InvalidValue {
                name: "ASHI_ADMIN_SOCKET",
                message: "must not live inside the durable repository root".to_owned(),
            });
        }

        let knot_authorization_url = value(
            &mut lookup,
            "ASHI_KNOT_AUTHORIZATION_URL",
            DEFAULT_KNOT_AUTHORIZATION_URL,
        )?;
        crate::KnotAuthorizer::new(&knot_authorization_url).map_err(|source| {
            ConfigError::InvalidValue {
                name: "ASHI_KNOT_AUTHORIZATION_URL",
                message: source.to_string(),
            }
        })?;
        let service_did = required_value(&mut lookup, "ASHI_SERVICE_DID")?;
        validate_service_did(&service_did)?;

        let defaults = RepositoryLimits::default();
        let limits = RepositoryLimits {
            maximum_object_bytes: parse_number(
                &mut lookup,
                "ASHI_MAXIMUM_OBJECT_BYTES",
                &defaults.maximum_object_bytes,
            )?,
            maximum_request_bytes: parse_number(
                &mut lookup,
                "ASHI_MAXIMUM_REQUEST_BYTES",
                &defaults.maximum_request_bytes,
            )?,
            maximum_concurrent_streams: parse_number(
                &mut lookup,
                "ASHI_MAXIMUM_CONCURRENT_STREAMS",
                &defaults.maximum_concurrent_streams,
            )?,
        };
        if limits.maximum_object_bytes == 0 {
            return Err(zero_error("ASHI_MAXIMUM_OBJECT_BYTES"));
        }
        if limits.maximum_request_bytes < limits.maximum_object_bytes {
            return Err(ConfigError::InvalidValue {
                name: "ASHI_MAXIMUM_REQUEST_BYTES",
                message: "must be at least ASHI_MAXIMUM_OBJECT_BYTES".to_owned(),
            });
        }
        if limits.maximum_concurrent_streams == 0 {
            return Err(zero_error("ASHI_MAXIMUM_CONCURRENT_STREAMS"));
        }

        let drain_seconds = parse_number(
            &mut lookup,
            "ASHI_DRAIN_TIMEOUT_SECONDS",
            &DEFAULT_DRAIN_SECONDS,
        )?;
        if drain_seconds == 0 {
            return Err(zero_error("ASHI_DRAIN_TIMEOUT_SECONDS"));
        }
        let gc_grace_seconds = parse_number(
            &mut lookup,
            "ASHI_GC_GRACE_SECONDS",
            &DEFAULT_GC_GRACE_SECONDS,
        )?;

        Ok(Self {
            data_listen,
            admin_socket,
            repository_root,
            knot_authorization_url,
            service_did,
            limits,
            drain_timeout: Duration::from_secs(drain_seconds),
            gc_grace: Duration::from_secs(gc_grace_seconds),
        })
    }
}

fn value(
    lookup: &mut impl FnMut(&str) -> Option<OsString>,
    name: &'static str,
    default: &str,
) -> Result<String, ConfigError> {
    match lookup(name) {
        Some(value) => value
            .into_string()
            .map_err(|_| ConfigError::NotUnicode { name }),
        None => Ok(default.to_owned()),
    }
}

fn required_value(
    lookup: &mut impl FnMut(&str) -> Option<OsString>,
    name: &'static str,
) -> Result<String, ConfigError> {
    let value = lookup(name).ok_or(ConfigError::Missing { name })?;
    value
        .into_string()
        .map_err(|_| ConfigError::NotUnicode { name })
}

fn parse_number<T>(
    lookup: &mut impl FnMut(&str) -> Option<OsString>,
    name: &'static str,
    default: &T,
) -> Result<T, ConfigError>
where
    T: std::str::FromStr + ToString,
    T::Err: std::fmt::Display,
{
    let raw = value(lookup, name, &default.to_string())?;
    raw.parse::<T>()
        .map_err(|source| ConfigError::InvalidValue {
            name,
            message: source.to_string(),
        })
}

fn require_absolute(name: &'static str, path: &std::path::Path) -> Result<(), ConfigError> {
    if path.is_absolute() {
        return Ok(());
    }
    Err(ConfigError::InvalidValue {
        name,
        message: "must be an absolute path".to_owned(),
    })
}

fn zero_error(name: &'static str) -> ConfigError {
    ConfigError::InvalidValue {
        name,
        message: "must be greater than zero".to_owned(),
    }
}

fn validate_service_did(value: &str) -> Result<(), ConfigError> {
    if value.starts_with("did:")
        && value.len() > "did:".len()
        && !value.contains('#')
        && !value.chars().any(char::is_whitespace)
    {
        return Ok(());
    }
    Err(ConfigError::InvalidValue {
        name: "ASHI_SERVICE_DID",
        message: "must be a Knot DID without a URL fragment".to_owned(),
    })
}

/// A process configuration failure.
#[derive(Clone, Debug, Error, Eq, PartialEq)]
#[non_exhaustive]
pub enum ConfigError {
    /// A required environment value was absent.
    #[error("{name} is required")]
    Missing {
        /// Environment variable name.
        name: &'static str,
    },
    /// An environment value was not valid Unicode.
    #[error("{name} is not valid Unicode")]
    NotUnicode {
        /// Environment variable name.
        name: &'static str,
    },
    /// An environment value could not be parsed or violated a process invariant.
    #[error("{name} is invalid: {message}")]
    InvalidValue {
        /// Environment variable name.
        name: &'static str,
        /// Actionable validation detail.
        message: String,
    },
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn defaults_bind_only_to_explicit_loopback_interfaces() {
        let config = from_values([]);

        assert!(config.data_listen.ip().is_loopback());
        assert_eq!(
            config.knot_authorization_url,
            DEFAULT_KNOT_AUTHORIZATION_URL
        );
        assert_eq!(config.service_did, "did:web:knot.example");
        assert!(config.admin_socket.is_absolute());
        assert!(config.repository_root.is_absolute());
    }

    #[test]
    fn public_data_listener_is_rejected() {
        let error = from_values_result([("ASHI_DATA_LISTEN", "0.0.0.0:50051")])
            .expect_err("public listener must be rejected");

        assert!(matches!(
            error,
            ConfigError::InvalidValue {
                name: "ASHI_DATA_LISTEN",
                ..
            }
        ));
    }

    #[test]
    fn request_limit_must_hold_one_maximum_object() {
        let error = from_values_result([
            ("ASHI_MAXIMUM_OBJECT_BYTES", "1024"),
            ("ASHI_MAXIMUM_REQUEST_BYTES", "512"),
        ])
        .expect_err("request limit must not be smaller");

        assert!(matches!(
            error,
            ConfigError::InvalidValue {
                name: "ASHI_MAXIMUM_REQUEST_BYTES",
                ..
            }
        ));
    }

    #[test]
    fn authorization_endpoint_must_be_explicit_loopback() {
        let error = from_values_result([(
            "ASHI_KNOT_AUTHORIZATION_URL",
            "https://knot.example/ashi/authorize",
        )])
        .expect_err("off-host bearer forwarding must be rejected");

        assert!(matches!(
            error,
            ConfigError::InvalidValue {
                name: "ASHI_KNOT_AUTHORIZATION_URL",
                ..
            }
        ));
    }

    #[test]
    fn service_did_is_the_strict_jwt_audience() {
        let error = from_values_result([("ASHI_SERVICE_DID", "did:web:knot.example#tangled_ashi")])
            .expect_err("a DID URL is not a service-auth audience DID");

        assert!(matches!(
            error,
            ConfigError::InvalidValue {
                name: "ASHI_SERVICE_DID",
                ..
            }
        ));
    }

    fn from_values<const N: usize>(values: [(&str, &str); N]) -> ServerConfig {
        from_values_result(values).expect("test configuration is valid")
    }

    fn from_values_result<const N: usize>(
        values: [(&str, &str); N],
    ) -> Result<ServerConfig, ConfigError> {
        let mut values: BTreeMap<_, _> = values
            .into_iter()
            .map(|(name, value)| (name.to_owned(), OsString::from(value)))
            .collect();
        values
            .entry("ASHI_SERVICE_DID".to_owned())
            .or_insert_with(|| OsString::from("did:web:knot.example"));
        ServerConfig::from_lookup(|name| values.get(name).cloned())
    }
}
