use std::error::Error;
use std::fmt;
use std::str::FromStr;

const MAX_IDENTIFIER_LENGTH: usize = 255;

/// Reports why an opaque Garami identifier was rejected.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum InvalidIdentifier {
    /// The identifier was empty.
    Empty,
    /// The identifier exceeded the supported length.
    TooLong {
        /// The maximum accepted UTF-8 byte length.
        maximum: usize,
    },
    /// The identifier contained whitespace or a control character.
    InvalidCharacter {
        /// The byte offset of the invalid character.
        offset: usize,
        /// The invalid character.
        character: char,
    },
}

impl fmt::Display for InvalidIdentifier {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => formatter.write_str("identifier must not be empty"),
            Self::TooLong { maximum } => {
                write!(formatter, "identifier must be at most {maximum} bytes")
            }
            Self::InvalidCharacter { offset, character } => {
                write!(
                    formatter,
                    "identifier contains invalid character {character:?} at byte {offset}"
                )
            }
        }
    }
}

impl Error for InvalidIdentifier {}

macro_rules! identifier {
    ($(#[$attribute:meta])* $name:ident) => {
        $(#[$attribute])*
        #[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
        pub struct $name(String);

        impl $name {
            /// Creates an identifier from an owned or borrowed string.
            ///
            /// Identifiers are opaque. Garami only rejects empty values, values longer than 255
            /// bytes, and values containing whitespace or control characters.
            ///
            /// # Errors
            ///
            /// Returns [`InvalidIdentifier`] when `value` does not meet those modest constraints.
            pub fn new(value: impl Into<String>) -> Result<Self, InvalidIdentifier> {
                let value = value.into();
                validate(&value)?;
                Ok(Self(value))
            }

            /// Returns the identifier as a string slice.
            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }

            /// Consumes the identifier and returns its owned string.
            #[must_use]
            pub fn into_string(self) -> String {
                self.0
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                self.as_str()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str(self.as_str())
            }
        }

        impl FromStr for $name {
            type Err = InvalidIdentifier;

            fn from_str(value: &str) -> Result<Self, Self::Err> {
                Self::new(value)
            }
        }

        impl TryFrom<String> for $name {
            type Error = InvalidIdentifier;

            fn try_from(value: String) -> Result<Self, Self::Error> {
                Self::new(value)
            }
        }
    };
}

identifier!(
    /// Identifies a repository within a Garami host.
    RepositoryId
);
identifier!(
    /// Identifies a Jujutsu change without tying it to a particular commit.
    ChangeId
);
identifier!(
    /// Identifies a point in a repository's Jujutsu operation history.
    OperationId
);

fn validate(value: &str) -> Result<(), InvalidIdentifier> {
    if value.is_empty() {
        return Err(InvalidIdentifier::Empty);
    }
    if value.len() > MAX_IDENTIFIER_LENGTH {
        return Err(InvalidIdentifier::TooLong {
            maximum: MAX_IDENTIFIER_LENGTH,
        });
    }
    if let Some((offset, character)) = value
        .char_indices()
        .find(|(_, c)| c.is_whitespace() || c.is_control())
    {
        return Err(InvalidIdentifier::InvalidCharacter { offset, character });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{InvalidIdentifier, OperationId, RepositoryId};

    #[test]
    fn identifiers_preserve_opaque_values() {
        let id = RepositoryId::new("repo/α").expect("identifier should be valid");

        assert_eq!(id.as_str(), "repo/α");
    }

    #[test]
    fn identifiers_reject_empty_values() {
        let error = OperationId::new("").expect_err("empty identifier should be rejected");

        assert_eq!(error, InvalidIdentifier::Empty);
    }

    #[test]
    fn identifiers_report_invalid_character_offsets() {
        let error = RepositoryId::new("repo name")
            .expect_err("identifier containing whitespace should be rejected");

        assert_eq!(
            error,
            InvalidIdentifier::InvalidCharacter {
                offset: 4,
                character: ' ',
            }
        );
    }
}
