//! Ashi server and local operator command entry point.

use std::process::ExitCode;
use std::sync::Arc;

use ashi::{
    AdminError, Command, CommandError, ConfigError, FilesystemStore, OperatorClient, RuntimeError,
    ServerConfig, help_text, run_operator,
};
use thiserror::Error;

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(Some(output)) => {
            println!("{output}");
            ExitCode::SUCCESS
        }
        Ok(None) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("ashi: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<Option<String>, MainError> {
    let command = Command::parse(std::env::args_os().skip(1))?;
    match command {
        Command::Help => Ok(Some(help_text().to_owned())),
        Command::Version => Ok(Some(format!("ashi {}", env!("CARGO_PKG_VERSION")))),
        Command::Serve => {
            let config = ServerConfig::from_env()?;
            let store = FilesystemStore::open(config.repository_root.clone(), config.gc_grace)?;
            ashi::serve(config, Arc::new(store), ashi::shutdown_signal()).await?;
            Ok(None)
        }
        operator_command => {
            let socket_path = ServerConfig::admin_socket_from_env()?;
            let client = OperatorClient::new(socket_path)?;
            Ok(Some(run_operator(operator_command, &client).await?))
        }
    }
}

#[derive(Debug, Error)]
enum MainError {
    #[error(transparent)]
    Command(#[from] CommandError),
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error(transparent)]
    Operator(#[from] ashi::OperatorError),
    #[error(transparent)]
    Admin(#[from] AdminError),
    #[error(transparent)]
    Runtime(#[from] RuntimeError),
}
