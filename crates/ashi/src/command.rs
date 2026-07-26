use std::ffi::OsString;
use std::path::PathBuf;

use thiserror::Error;

use crate::{OperatorClient, OperatorError};

/// Parsed Ashi process or operator command.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum Command {
    /// Starts the dual-plane repository service.
    Serve,
    /// Verifies one hosted repository.
    Fsck {
        /// Stable repository DID.
        repository_id: String,
    },
    /// Reclaims old unreachable objects from one repository.
    Gc {
        /// Stable repository DID.
        repository_id: String,
    },
    /// Writes a provider-neutral archive.
    Backup {
        /// Stable repository DID.
        repository_id: String,
        /// Absolute archive destination.
        destination: PathBuf,
    },
    /// Restores a provider-neutral archive.
    Restore {
        /// Absolute archive source.
        source: PathBuf,
        /// Stable identity for the restored repository.
        repository_id: String,
    },
    /// Prints command help.
    Help,
    /// Prints the Ashi version.
    Version,
}

impl Command {
    /// Parses process arguments after the executable name.
    ///
    /// # Errors
    ///
    /// Returns [`CommandError`] when a command is unknown or has the wrong argument shape.
    pub fn parse(arguments: impl IntoIterator<Item = OsString>) -> Result<Self, CommandError> {
        let mut arguments = arguments.into_iter();
        let Some(raw_command) = arguments.next() else {
            return Ok(Self::Help);
        };
        let command = raw_command
            .to_str()
            .ok_or(CommandError::NonUnicodeCommand)?;
        match command {
            "serve" => no_more(arguments, Self::Serve),
            "fsck" => one_repository(arguments, |repository_id| Self::Fsck { repository_id }),
            "gc" => one_repository(arguments, |repository_id| Self::Gc { repository_id }),
            "backup" => {
                let repository_id = required_repository(&mut arguments, "backup")?;
                let destination = required_path(&mut arguments, "backup")?;
                no_more(
                    arguments,
                    Self::Backup {
                        repository_id,
                        destination,
                    },
                )
            }
            "restore" => {
                let source = required_path(&mut arguments, "restore")?;
                let repository_id = required_repository(&mut arguments, "restore")?;
                no_more(
                    arguments,
                    Self::Restore {
                        source,
                        repository_id,
                    },
                )
            }
            "help" | "-h" | "--help" => no_more(arguments, Self::Help),
            "version" | "-V" | "--version" => no_more(arguments, Self::Version),
            _ => Err(CommandError::Unknown {
                command: command.to_owned(),
            }),
        }
    }

    /// Returns whether the command uses the local operator API.
    #[must_use]
    pub fn is_operator_command(&self) -> bool {
        matches!(
            self,
            Self::Fsck { .. } | Self::Gc { .. } | Self::Backup { .. } | Self::Restore { .. }
        )
    }
}

/// Runs one parsed local operator command.
///
/// # Errors
///
/// Returns [`CommandError`] when `command` is not an operator command or Ashi rejects the request.
pub async fn run_operator(
    command: Command,
    client: &OperatorClient,
) -> Result<String, CommandError> {
    match command {
        Command::Fsck { repository_id } => {
            let report = client.fsck(&repository_id).await?;
            Ok(report_text("fsck", &repository_id, &report))
        }
        Command::Gc { repository_id } => {
            let report = client.gc(&repository_id).await?;
            Ok(report_text("gc", &repository_id, &report))
        }
        Command::Backup {
            repository_id,
            destination,
        } => {
            client.backup(&repository_id, &destination).await?;
            Ok(format!(
                "backed up {repository_id} to {}",
                destination.display()
            ))
        }
        Command::Restore {
            source,
            repository_id,
        } => {
            client.restore(&source, &repository_id).await?;
            Ok(format!(
                "restored {repository_id} from {}",
                source.display()
            ))
        }
        _ => Err(CommandError::NotOperatorCommand),
    }
}

/// Returns the stable command-line help text.
#[must_use]
pub const fn help_text() -> &'static str {
    "Usage:
  ashi serve
  ashi fsck <repository-did>
  ashi gc <repository-did>
  ashi backup <repository-did> <absolute-destination>
  ashi restore <absolute-source> <repository-did>

Operator commands connect to ASHI_ADMIN_SOCKET (default: /run/ashi/admin.sock).
"
}

fn report_text(operation: &str, repository_id: &str, report: &crate::MaintenanceReport) -> String {
    format!(
        "{operation} {repository_id}: inspected={}, changed={}",
        report.inspected_objects, report.changed_objects
    )
}

fn one_repository(
    mut arguments: impl Iterator<Item = OsString>,
    command: impl FnOnce(String) -> Command,
) -> Result<Command, CommandError> {
    let repository_id = required_repository(&mut arguments, "repository operation")?;
    no_more(arguments, command(repository_id))
}

fn required_repository(
    arguments: &mut impl Iterator<Item = OsString>,
    command: &'static str,
) -> Result<String, CommandError> {
    let value = arguments
        .next()
        .ok_or(CommandError::MissingArgument { command })?;
    value
        .into_string()
        .map_err(|_| CommandError::NonUnicodeRepositoryId)
}

fn required_path(
    arguments: &mut impl Iterator<Item = OsString>,
    command: &'static str,
) -> Result<PathBuf, CommandError> {
    arguments
        .next()
        .map(PathBuf::from)
        .ok_or(CommandError::MissingArgument { command })
}

fn no_more(
    mut arguments: impl Iterator<Item = OsString>,
    command: Command,
) -> Result<Command, CommandError> {
    if arguments.next().is_some() {
        return Err(CommandError::UnexpectedArgument);
    }
    Ok(command)
}

/// An Ashi command parsing or execution failure.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum CommandError {
    /// The command name was not Unicode.
    #[error("Ashi command name is not valid Unicode")]
    NonUnicodeCommand,
    /// A repository DID was not Unicode.
    #[error("repository DID is not valid Unicode")]
    NonUnicodeRepositoryId,
    /// The requested command does not exist.
    #[error("unknown Ashi command {command:?}")]
    Unknown {
        /// Rejected command name.
        command: String,
    },
    /// A required positional argument was absent.
    #[error("{command} requires more arguments")]
    MissingArgument {
        /// Command whose arguments were incomplete.
        command: &'static str,
    },
    /// A command received extra positional arguments.
    #[error("unexpected extra command argument")]
    UnexpectedArgument,
    /// A non-operator command was passed to [`run_operator`].
    #[error("command is not an operator operation")]
    NotOperatorCommand,
    /// The Ashi operator API request failed.
    #[error(transparent)]
    Operator(#[from] OperatorError),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_backup_without_requiring_utf8_archive_paths() {
        let command = Command::parse([
            OsString::from("backup"),
            OsString::from("did:plc:repo"),
            OsString::from("/var/backups/repo.garami"),
        ])
        .expect("backup command");

        assert_eq!(
            command,
            Command::Backup {
                repository_id: "did:plc:repo".to_owned(),
                destination: PathBuf::from("/var/backups/repo.garami"),
            }
        );
    }

    #[test]
    fn rejects_extra_arguments() {
        let error = Command::parse([
            OsString::from("fsck"),
            OsString::from("did:plc:repo"),
            OsString::from("extra"),
        ])
        .expect_err("extra arguments must be rejected");

        assert!(matches!(error, CommandError::UnexpectedArgument));
    }
}
