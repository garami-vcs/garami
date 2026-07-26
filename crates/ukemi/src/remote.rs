use std::error::Error;
use std::fmt;
use std::str::FromStr;

use garami::RepositoryId;
use http::Uri;

/// A configured native remote.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Remote {
    name: RemoteName,
    endpoint: RemoteEndpoint,
    repository: RepositoryId,
    account: Option<String>,
}

impl Remote {
    /// Creates a remote without an account preference.
    #[must_use]
    pub fn new(name: RemoteName, endpoint: RemoteEndpoint, repository: RepositoryId) -> Self {
        Self {
            name,
            endpoint,
            repository,
            account: None,
        }
    }

    /// Sets the account DID to use when authenticating writes.
    #[must_use]
    pub fn with_account(mut self, account: impl Into<String>) -> Self {
        self.account = Some(account.into());
        self
    }

    /// Returns the local remote name.
    #[must_use]
    pub fn name(&self) -> &RemoteName {
        &self.name
    }

    /// Returns the Ashi HTTPS endpoint.
    #[must_use]
    pub fn endpoint(&self) -> &RemoteEndpoint {
        &self.endpoint
    }

    /// Returns the stable hosted repository identity.
    #[must_use]
    pub fn repository(&self) -> &RepositoryId {
        &self.repository
    }

    /// Returns the preferred account DID, if one was configured.
    #[must_use]
    pub fn account(&self) -> Option<&str> {
        self.account.as_deref()
    }
}

/// A validated local name for an Ukemi remote.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct RemoteName(String);

impl RemoteName {
    /// Creates a remote name.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidRemote`] when the name is empty or contains characters
    /// that would make its repository-configuration path ambiguous.
    pub fn new(value: impl Into<String>) -> Result<Self, InvalidRemote> {
        let value = value.into();
        if value.is_empty() {
            return Err(InvalidRemote::EmptyName);
        }
        if let Some((offset, character)) = value.char_indices().find(|(_, character)| {
            character.is_control()
                || character.is_whitespace()
                || matches!(character, '.' | '"' | '\'' | '[' | ']')
        }) {
            return Err(InvalidRemote::InvalidNameCharacter { offset, character });
        }
        Ok(Self(value))
    }

    /// Returns the name as a string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for RemoteName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for RemoteName {
    type Err = InvalidRemote;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::new(value)
    }
}

/// A validated HTTPS endpoint for an Ashi server.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct RemoteEndpoint(String);

impl RemoteEndpoint {
    /// Creates an HTTPS endpoint.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidRemote`] when the endpoint is not an absolute HTTPS
    /// URI with an authority component.
    pub fn new(value: impl Into<String>) -> Result<Self, InvalidRemote> {
        let value = value.into();
        let uri = value
            .parse::<Uri>()
            .map_err(|source| InvalidRemote::InvalidEndpoint {
                message: source.to_string(),
            })?;
        if uri.scheme_str() != Some("https") || uri.authority().is_none() {
            return Err(InvalidRemote::EndpointMustUseHttps);
        }
        Ok(Self(value))
    }

    /// Returns the endpoint as a string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for RemoteEndpoint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for RemoteEndpoint {
    type Err = InvalidRemote;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::new(value)
    }
}

/// Reports why an Ukemi remote definition was rejected.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum InvalidRemote {
    /// The remote name was empty.
    EmptyName,
    /// The remote name contained a character not allowed in config keys.
    InvalidNameCharacter {
        /// The UTF-8 byte offset of the invalid character.
        offset: usize,
        /// The invalid character.
        character: char,
    },
    /// The endpoint could not be parsed.
    InvalidEndpoint {
        /// The URI parser's diagnostic.
        message: String,
    },
    /// Native v1 remotes use HTTPS only.
    EndpointMustUseHttps,
}

impl fmt::Display for InvalidRemote {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyName => formatter.write_str("remote name must not be empty"),
            Self::InvalidNameCharacter { offset, character } => write!(
                formatter,
                "remote name contains invalid character {character:?} at byte {offset}"
            ),
            Self::InvalidEndpoint { message } => {
                write!(formatter, "remote endpoint is not a valid URI: {message}")
            }
            Self::EndpointMustUseHttps => {
                formatter.write_str("remote endpoint must be an absolute https:// URI")
            }
        }
    }
}

impl Error for InvalidRemote {}

#[cfg(test)]
mod tests {
    use super::{InvalidRemote, RemoteEndpoint, RemoteName};

    #[test]
    fn remote_names_are_safe_configuration_keys() {
        assert_eq!(RemoteName::new("origin").unwrap().as_str(), "origin");
        assert!(matches!(
            RemoteName::new("team.origin"),
            Err(InvalidRemote::InvalidNameCharacter {
                offset: 4,
                character: '.'
            })
        ));
    }

    #[test]
    fn native_endpoints_require_https() {
        assert!(RemoteEndpoint::new("https://knot.example").is_ok());
        assert_eq!(
            RemoteEndpoint::new("http://knot.example").unwrap_err(),
            InvalidRemote::EndpointMustUseHttps
        );
        assert_eq!(
            RemoteEndpoint::new("/relative").unwrap_err(),
            InvalidRemote::EndpointMustUseHttps
        );
    }
}
