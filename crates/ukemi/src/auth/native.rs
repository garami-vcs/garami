use std::collections::BTreeSet;
use std::fmt;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use atrium_api::agent::{Agent, SessionManager as _};
use atrium_api::com::atproto::server::get_service_auth;
use atrium_api::types::string::{Did, Nsid};
use atrium_common::store::Store;
use atrium_identity::did::{CommonDidResolver, CommonDidResolverConfig, DEFAULT_PLC_DIRECTORY_URL};
use atrium_identity::handle::{
    AtprotoHandleResolver, AtprotoHandleResolverConfig, DohDnsTxtResolver, DohDnsTxtResolverConfig,
};
use atrium_oauth::store::session::{Session, SessionStore};
use atrium_oauth::store::state::{InternalStateData, StateStore};
use atrium_oauth::{
    AtprotoLocalhostClientMetadata, AuthorizeOptions, CallbackParams, DefaultHttpClient,
    KnownScope, OAuthClient, OAuthClientConfig, OAuthResolverConfig, Scope,
};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};

#[cfg(any(target_os = "macos", target_os = "windows"))]
const CREDENTIAL_SERVICE: &str = "sh.tangled.ukemi.oauth";
const SESSION_PREFIX: &str = "session:";
const SESSION_REDIRECT_PREFIX: &str = "session-redirect:";
const STATE_PREFIX: &str = "state:";
const ACCOUNT_INDEX_KEY: &str = "index:accounts";
const STATE_INDEX_KEY: &str = "index:states";
const CALLBACK_TIMEOUT: Duration = Duration::from_secs(5 * 60);
const MAX_CALLBACK_REQUEST_BYTES: usize = 16 * 1024;
const DOH_SERVICE_URL: &str = "https://dns.google/dns-query";

/// The AT Protocol method for which Ukemi requests service authorization.
pub const SERVICE_AUTH_METHOD: &str = "sh.tangled.repo.push";

/// The service fragment used to locate Ashi in a Knot DID document.
///
/// `com.atproto.server.getServiceAuth` accepts a DID—not a DID URL—as its
/// audience, so the JWT audience is the Knot DID while this fragment selects
/// the corresponding service endpoint.
pub const TANGLED_ASHI_SERVICE: &str = "#tangled_ashi";

/// A short-lived AT Protocol service-auth JWT.
///
/// Debug output is redacted. Call [`Self::expose_secret`] only at the HTTP
/// authorization boundary.
pub struct ServiceAuthToken(String);

impl ServiceAuthToken {
    /// Exposes the bearer token for the Ashi authorization request.
    #[must_use]
    pub fn expose_secret(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for ServiceAuthToken {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ServiceAuthToken([REDACTED])")
    }
}

/// Built-in native AT Protocol authentication.
///
/// Sessions, refresh tokens, and `DPoP` keys are serialized only into the OS
/// credential store. Repository configuration may contain an account DID but
/// never secret material.
#[derive(Clone)]
pub struct NativeAuth {
    credentials: CredentialStores<PlatformSecretVault>,
}

impl NativeAuth {
    /// Opens the platform credential store.
    ///
    /// Native persistence is currently supported by the macOS Keychain and
    /// Windows Credential Manager. Other platforms must configure the
    /// explicit credential-command override.
    ///
    /// # Errors
    ///
    /// Returns [`NativeAuthError::UnsupportedPlatform`] when no reviewed
    /// persistent platform adapter is compiled.
    pub fn new() -> Result<Self, NativeAuthError> {
        #[cfg(any(target_os = "macos", target_os = "windows"))]
        {
            Ok(Self {
                credentials: CredentialStores::new(PlatformSecretVault),
            })
        }
        #[cfg(not(any(target_os = "macos", target_os = "windows")))]
        {
            Err(NativeAuthError::UnsupportedPlatform)
        }
    }

    /// Runs PAR/PKCE/DPoP authorization and waits for the loopback callback.
    ///
    /// `present_url` should display the URL to the user or open it in a
    /// browser. The returned DID identifies the stored OAuth session.
    ///
    /// # Errors
    ///
    /// Fails on resolver, authorization, callback, timeout, or secure-storage
    /// errors. Unknown and replayed callback state is rejected by Atrium.
    pub async fn login(
        &self,
        handle: &str,
        present_url: impl FnOnce(&str) -> Result<(), NativeAuthError>,
    ) -> Result<String, NativeAuthError> {
        let listener = LoopbackCallback::bind().await?;
        let redirect_uri = listener.redirect_uri();
        let client = oauth_client(self.credentials.clone(), &redirect_uri)?;
        let authorization_url = client
            .authorize(
                handle,
                AuthorizeOptions {
                    redirect_uri: Some(redirect_uri.clone()),
                    scopes: oauth_scopes(),
                    ..AuthorizeOptions::default()
                },
            )
            .await?;
        present_url(&authorization_url)?;
        let mut callback = listener.receive().await?;
        let callback_result = client.callback(callback.params.clone()).await;
        let (session, _) = match callback_result {
            Ok(result) => {
                callback.success().await?;
                result
            }
            Err(error) => {
                callback.failure().await?;
                return Err(error.into());
            }
        };
        let did = session
            .did()
            .await
            .ok_or(NativeAuthError::MissingSessionDid)?;
        if let Err(error) = self
            .credentials
            .set_session_redirect(&did, &redirect_uri)
            .await
        {
            let _ = Store::<Did, Session>::del(&self.credentials, &did).await;
            return Err(error.into());
        }
        Ok(did.as_ref().to_owned())
    }

    /// Lists account DIDs with sessions in secure storage.
    ///
    /// # Errors
    ///
    /// Returns a secure-storage or decoding error.
    pub async fn accounts(&self) -> Result<Vec<String>, NativeAuthError> {
        self.credentials
            .accounts()
            .await
            .map_err(NativeAuthError::from)
    }

    /// Checks whether an account has a locally stored OAuth session.
    ///
    /// This does not contact the PDS or refresh credentials.
    ///
    /// # Errors
    ///
    /// Returns a DID validation, secure-storage, or decoding error.
    pub async fn has_session(&self, account_did: &str) -> Result<bool, NativeAuthError> {
        let did = parse_did(account_did)?;
        Ok(self.credentials.get(&did).await?.is_some())
    }

    /// Removes an account's local OAuth session and `DPoP` key.
    ///
    /// # Errors
    ///
    /// Returns a DID validation or secure-storage error.
    pub async fn logout(&self, account_did: &str) -> Result<(), NativeAuthError> {
        let did = parse_did(account_did)?;
        self.credentials.del(&did).await?;
        Ok(())
    }

    /// Requests a short-lived service-auth JWT for an Ashi push.
    ///
    /// The audience is the Knot DID that owns the `#tangled_ashi` service and
    /// the method is always `sh.tangled.repo.push`.
    ///
    /// # Errors
    ///
    /// Fails if the account cannot be restored or the PDS rejects the
    /// `com.atproto.server.getServiceAuth` request.
    pub async fn service_auth_for_push(
        &self,
        account_did: &str,
        knot_did: &str,
    ) -> Result<ServiceAuthToken, NativeAuthError> {
        let account = parse_did(account_did)?;
        let audience = parse_did(knot_did)?;
        let redirect_uri = self
            .credentials
            .session_redirect(&account)
            .await?
            .ok_or_else(|| NativeAuthError::MissingSessionContext(account.as_ref().to_owned()))?;
        let client = oauth_client(self.credentials.clone(), &redirect_uri)?;
        let session = client.restore(&account).await?;
        let agent = Agent::new(session);
        let method = SERVICE_AUTH_METHOD
            .parse::<Nsid>()
            .map_err(|error| NativeAuthError::InvalidMethod(error.to_string()))?;
        let output = agent
            .api
            .com
            .atproto
            .server
            .get_service_auth(
                get_service_auth::ParametersData {
                    aud: audience,
                    exp: None,
                    lxm: Some(method),
                }
                .into(),
            )
            .await
            .map_err(|error| NativeAuthError::ServiceAuth(error.to_string()))?;
        Ok(ServiceAuthToken(output.token.clone()))
    }
}

impl fmt::Debug for NativeAuth {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("NativeAuth { credentials: [REDACTED] }")
    }
}

type NativeOAuthClient = OAuthClient<
    CredentialStores<PlatformSecretVault>,
    CredentialStores<PlatformSecretVault>,
    CommonDidResolver<DefaultHttpClient>,
    AtprotoHandleResolver<DohDnsTxtResolver<DefaultHttpClient>, DefaultHttpClient>,
>;

fn oauth_client(
    credentials: CredentialStores<PlatformSecretVault>,
    redirect_uri: &str,
) -> Result<NativeOAuthClient, NativeAuthError> {
    let http_client = Arc::new(DefaultHttpClient::default());
    let did_resolver = CommonDidResolver::new(CommonDidResolverConfig {
        plc_directory_url: DEFAULT_PLC_DIRECTORY_URL.to_owned(),
        http_client: Arc::clone(&http_client),
    });
    let dns_txt_resolver = DohDnsTxtResolver::new(DohDnsTxtResolverConfig {
        service_url: DOH_SERVICE_URL.to_owned(),
        http_client: Arc::clone(&http_client),
    });
    let handle_resolver = AtprotoHandleResolver::new(AtprotoHandleResolverConfig {
        dns_txt_resolver,
        http_client,
    });
    // Atrium keeps these concrete configuration types private while exposing
    // them as fields, so they cannot be named more explicitly here.
    #[allow(clippy::default_trait_access)]
    let config = OAuthClientConfig {
        client_metadata: AtprotoLocalhostClientMetadata {
            redirect_uris: Some(vec![redirect_uri.to_owned()]),
            scopes: Some(oauth_scopes()),
        },
        keys: None,
        resolver: OAuthResolverConfig {
            did_resolver,
            handle_resolver,
            authorization_server_metadata: Default::default(),
            protected_resource_metadata: Default::default(),
        },
        state_store: credentials.clone(),
        session_store: credentials,
    };
    OAuthClient::new(config).map_err(NativeAuthError::from)
}

fn oauth_scopes() -> Vec<Scope> {
    vec![
        Scope::Known(KnownScope::Atproto),
        Scope::Known(KnownScope::TransitionGeneric),
    ]
}

fn parse_did(value: &str) -> Result<Did, NativeAuthError> {
    value
        .parse::<Did>()
        .map_err(|error| NativeAuthError::InvalidDid(error.to_string()))
}

#[derive(Clone)]
struct CredentialStores<V> {
    vault: V,
}

impl<V> CredentialStores<V> {
    fn new(vault: V) -> Self {
        Self { vault }
    }
}

impl<V> CredentialStores<V>
where
    V: SecretVault,
{
    async fn accounts(&self) -> Result<Vec<String>, StoreError> {
        let vault = self.vault.clone();
        run_vault(move || read_index(&vault, ACCOUNT_INDEX_KEY))
            .await
            .map(|accounts| accounts.into_iter().collect())
    }

    async fn session_redirect(&self, account: &Did) -> Result<Option<String>, StoreError> {
        let vault = self.vault.clone();
        let key = format!("{SESSION_REDIRECT_PREFIX}{}", account.as_ref());
        run_vault(move || read_json(&vault, &key)).await
    }

    async fn set_session_redirect(
        &self,
        account: &Did,
        redirect_uri: &str,
    ) -> Result<(), StoreError> {
        let vault = self.vault.clone();
        let key = format!("{SESSION_REDIRECT_PREFIX}{}", account.as_ref());
        let redirect_uri = redirect_uri.to_owned();
        run_vault(move || write_json(&vault, &key, &redirect_uri)).await
    }
}

impl<V> Store<Did, Session> for CredentialStores<V>
where
    V: SecretVault,
{
    type Error = StoreError;

    async fn get(&self, key: &Did) -> Result<Option<Session>, Self::Error> {
        let vault = self.vault.clone();
        let key = format!("{SESSION_PREFIX}{}", key.as_ref());
        run_vault(move || read_json(&vault, &key)).await
    }

    async fn set(&self, key: Did, value: Session) -> Result<(), Self::Error> {
        let vault = self.vault.clone();
        let account = key.as_ref().to_owned();
        run_vault(move || {
            let session_key = format!("{SESSION_PREFIX}{account}");
            write_json(&vault, &session_key, &value)?;
            let mut accounts = read_index(&vault, ACCOUNT_INDEX_KEY)?;
            accounts.insert(account);
            if let Err(error) = write_index(&vault, ACCOUNT_INDEX_KEY, &accounts) {
                let _ = vault.delete(&session_key);
                return Err(error);
            }
            Ok(())
        })
        .await
    }

    async fn del(&self, key: &Did) -> Result<(), Self::Error> {
        let vault = self.vault.clone();
        let account = key.as_ref().to_owned();
        run_vault(move || {
            vault.delete(&format!("{SESSION_PREFIX}{account}"))?;
            vault.delete(&format!("{SESSION_REDIRECT_PREFIX}{account}"))?;
            let mut accounts = read_index(&vault, ACCOUNT_INDEX_KEY)?;
            accounts.remove(&account);
            write_index(&vault, ACCOUNT_INDEX_KEY, &accounts)
        })
        .await
    }

    async fn clear(&self) -> Result<(), Self::Error> {
        let vault = self.vault.clone();
        run_vault(move || {
            let accounts = read_index(&vault, ACCOUNT_INDEX_KEY)?;
            for account in &accounts {
                vault.delete(&format!("{SESSION_PREFIX}{account}"))?;
                vault.delete(&format!("{SESSION_REDIRECT_PREFIX}{account}"))?;
            }
            vault.delete(ACCOUNT_INDEX_KEY)
        })
        .await
    }
}

impl<V> SessionStore for CredentialStores<V> where V: SecretVault {}

impl<V> Store<String, InternalStateData> for CredentialStores<V>
where
    V: SecretVault,
{
    type Error = StoreError;

    async fn get(&self, key: &String) -> Result<Option<InternalStateData>, Self::Error> {
        let vault = self.vault.clone();
        let key = format!("{STATE_PREFIX}{key}");
        run_vault(move || read_json(&vault, &key)).await
    }

    async fn set(&self, key: String, value: InternalStateData) -> Result<(), Self::Error> {
        let vault = self.vault.clone();
        run_vault(move || {
            let state_key = format!("{STATE_PREFIX}{key}");
            write_json(&vault, &state_key, &value)?;
            let mut states = read_index(&vault, STATE_INDEX_KEY)?;
            states.insert(key);
            if let Err(error) = write_index(&vault, STATE_INDEX_KEY, &states) {
                let _ = vault.delete(&state_key);
                return Err(error);
            }
            Ok(())
        })
        .await
    }

    async fn del(&self, key: &String) -> Result<(), Self::Error> {
        let vault = self.vault.clone();
        let key = key.clone();
        run_vault(move || {
            vault.delete(&format!("{STATE_PREFIX}{key}"))?;
            let mut states = read_index(&vault, STATE_INDEX_KEY)?;
            states.remove(&key);
            write_index(&vault, STATE_INDEX_KEY, &states)
        })
        .await
    }

    async fn clear(&self) -> Result<(), Self::Error> {
        let vault = self.vault.clone();
        run_vault(move || clear_indexed(&vault, STATE_PREFIX, STATE_INDEX_KEY)).await
    }
}

impl<V> StateStore for CredentialStores<V> where V: SecretVault {}

async fn run_vault<T>(
    operation: impl FnOnce() -> Result<T, StoreError> + Send + 'static,
) -> Result<T, StoreError>
where
    T: Send + 'static,
{
    tokio::task::spawn_blocking(operation)
        .await
        .map_err(StoreError::Join)?
}

fn read_json<T: DeserializeOwned>(
    vault: &impl SecretVault,
    key: &str,
) -> Result<Option<T>, StoreError> {
    vault
        .get(key)?
        .map(|secret| serde_json::from_slice(&secret).map_err(StoreError::Decode))
        .transpose()
}

fn write_json(
    vault: &impl SecretVault,
    key: &str,
    value: &impl Serialize,
) -> Result<(), StoreError> {
    let secret = serde_json::to_vec(value).map_err(StoreError::Encode)?;
    vault.set(key, &secret)
}

fn read_index(vault: &impl SecretVault, key: &str) -> Result<BTreeSet<String>, StoreError> {
    Ok(read_json(vault, key)?.unwrap_or_default())
}

fn write_index(
    vault: &impl SecretVault,
    key: &str,
    values: &BTreeSet<String>,
) -> Result<(), StoreError> {
    if values.is_empty() {
        vault.delete(key)
    } else {
        write_json(vault, key, values)
    }
}

fn clear_indexed(
    vault: &impl SecretVault,
    value_prefix: &str,
    index_key: &str,
) -> Result<(), StoreError> {
    for key in read_index(vault, index_key)? {
        vault.delete(&format!("{value_prefix}{key}"))?;
    }
    vault.delete(index_key)
}

trait SecretVault: Clone + Send + Sync + 'static {
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, StoreError>;
    fn set(&self, key: &str, secret: &[u8]) -> Result<(), StoreError>;
    fn delete(&self, key: &str) -> Result<(), StoreError>;
}

#[derive(Clone, Debug)]
struct PlatformSecretVault;

#[cfg(any(target_os = "macos", target_os = "windows"))]
impl SecretVault for PlatformSecretVault {
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, StoreError> {
        let entry = keyring::Entry::new(CREDENTIAL_SERVICE, key).map_err(StoreError::Keyring)?;
        match entry.get_secret() {
            Ok(secret) => Ok(Some(secret)),
            Err(keyring::Error::NoEntry) => Ok(None),
            Err(error) => Err(StoreError::Keyring(error)),
        }
    }

    fn set(&self, key: &str, secret: &[u8]) -> Result<(), StoreError> {
        keyring::Entry::new(CREDENTIAL_SERVICE, key)
            .and_then(|entry| entry.set_secret(secret))
            .map_err(StoreError::Keyring)
    }

    fn delete(&self, key: &str) -> Result<(), StoreError> {
        let entry = keyring::Entry::new(CREDENTIAL_SERVICE, key).map_err(StoreError::Keyring)?;
        match entry.delete_credential() {
            Ok(()) | Err(keyring::Error::NoEntry) => Ok(()),
            Err(error) => Err(StoreError::Keyring(error)),
        }
    }
}

#[cfg(not(any(target_os = "macos", target_os = "windows")))]
impl SecretVault for PlatformSecretVault {
    fn get(&self, _key: &str) -> Result<Option<Vec<u8>>, StoreError> {
        Err(StoreError::UnsupportedPlatform)
    }

    fn set(&self, _key: &str, _secret: &[u8]) -> Result<(), StoreError> {
        Err(StoreError::UnsupportedPlatform)
    }

    fn delete(&self, _key: &str) -> Result<(), StoreError> {
        Err(StoreError::UnsupportedPlatform)
    }
}

struct LoopbackCallback {
    listener: TcpListener,
    redirect_uri: String,
}

impl LoopbackCallback {
    async fn bind() -> Result<Self, NativeAuthError> {
        let listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .map_err(NativeAuthError::BindCallback)?;
        let address = listener
            .local_addr()
            .map_err(NativeAuthError::BindCallback)?;
        Ok(Self {
            listener,
            redirect_uri: format!("http://{address}/callback"),
        })
    }

    fn redirect_uri(&self) -> String {
        self.redirect_uri.clone()
    }

    async fn receive(self) -> Result<PendingCallback, NativeAuthError> {
        tokio::time::timeout(CALLBACK_TIMEOUT, self.receive_inner())
            .await
            .map_err(|_| NativeAuthError::CallbackTimeout)?
    }

    async fn receive_inner(self) -> Result<PendingCallback, NativeAuthError> {
        loop {
            let (mut stream, _) = self
                .listener
                .accept()
                .await
                .map_err(NativeAuthError::AcceptCallback)?;
            match parse_callback_request(&mut stream).await {
                Ok(params) => {
                    return Ok(PendingCallback { params, stream });
                }
                Err(error) => {
                    respond(
                        &mut stream,
                        "400 Bad Request",
                        "Invalid Ukemi OAuth callback.",
                    )
                    .await?;
                    if !matches!(error, NativeAuthError::UnrelatedCallback) {
                        return Err(error);
                    }
                }
            }
        }
    }
}

struct PendingCallback {
    params: CallbackParams,
    stream: TcpStream,
}

impl PendingCallback {
    async fn success(&mut self) -> Result<(), NativeAuthError> {
        respond(
            &mut self.stream,
            "200 OK",
            "Ukemi authentication succeeded. You may close this window.",
        )
        .await
    }

    async fn failure(&mut self) -> Result<(), NativeAuthError> {
        respond(
            &mut self.stream,
            "400 Bad Request",
            "Ukemi rejected the OAuth callback. Return to the terminal for details.",
        )
        .await
    }
}

async fn parse_callback_request(stream: &mut TcpStream) -> Result<CallbackParams, NativeAuthError> {
    let mut request = Vec::with_capacity(1024);
    loop {
        let mut chunk = [0_u8; 1024];
        let count = stream
            .read(&mut chunk)
            .await
            .map_err(NativeAuthError::ReadCallback)?;
        if count == 0 {
            return Err(NativeAuthError::MalformedCallback);
        }
        request.extend_from_slice(&chunk[..count]);
        if request.windows(4).any(|window| window == b"\r\n\r\n") {
            break;
        }
        if request.len() > MAX_CALLBACK_REQUEST_BYTES {
            return Err(NativeAuthError::CallbackTooLarge);
        }
    }
    let request = std::str::from_utf8(&request).map_err(|_| NativeAuthError::MalformedCallback)?;
    let request_target = request
        .lines()
        .next()
        .and_then(|line| line.strip_prefix("GET "))
        .and_then(|line| line.split_once(' ').map(|(target, _)| target))
        .ok_or(NativeAuthError::MalformedCallback)?;
    let (path, query) = request_target
        .split_once('?')
        .ok_or(NativeAuthError::UnrelatedCallback)?;
    if path != "/callback" {
        return Err(NativeAuthError::UnrelatedCallback);
    }
    serde_html_form::from_str(query).map_err(NativeAuthError::DecodeCallback)
}

async fn respond(
    stream: &mut TcpStream,
    status: &str,
    message: &str,
) -> Result<(), NativeAuthError> {
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: text/plain; charset=utf-8\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{message}",
        message.len()
    );
    stream
        .write_all(response.as_bytes())
        .await
        .map_err(NativeAuthError::WriteCallback)
}

/// Failures from native OAuth, callback handling, and secure persistence.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum NativeAuthError {
    /// This target has no reviewed persistent OS credential-store adapter.
    #[error(
        "native Ukemi OAuth secure storage is supported on macOS and Windows; configure \
         JJ_UKE_CREDENTIAL_COMMAND for an explicit headless credential provider"
    )]
    UnsupportedPlatform,
    /// An account or service audience was not a valid DID.
    #[error("invalid AT Protocol DID: {0}")]
    InvalidDid(String),
    /// The fixed service-auth method failed validation.
    #[error("invalid service-auth method: {0}")]
    InvalidMethod(String),
    /// Atrium rejected authorization, callback validation, or restoration.
    #[error("AT Protocol OAuth failed: {0}")]
    OAuth(#[from] atrium_oauth::Error),
    /// The PDS rejected service authorization.
    #[error("AT Protocol service authorization failed: {0}")]
    ServiceAuth(String),
    /// The caller could not present the authorization URL.
    #[error("failed to present the OAuth authorization URL: {0}")]
    PresentAuthorization(String),
    /// The completed OAuth session did not expose its subject DID.
    #[error("OAuth completed without an account DID")]
    MissingSessionDid,
    /// The session predates storage of its loopback OAuth client identity.
    #[error(
        "OAuth session for {0} has no stored loopback client identity; run `jj uke auth login` \
         again"
    )]
    MissingSessionContext(String),
    /// Binding the loopback callback failed.
    #[error("failed to bind OAuth loopback callback: {0}")]
    BindCallback(io::Error),
    /// Accepting a loopback callback failed.
    #[error("failed to accept OAuth loopback callback: {0}")]
    AcceptCallback(io::Error),
    /// Reading a loopback callback failed.
    #[error("failed to read OAuth loopback callback: {0}")]
    ReadCallback(io::Error),
    /// Writing the loopback response failed.
    #[error("failed to answer OAuth loopback callback: {0}")]
    WriteCallback(io::Error),
    /// The callback request was not the expected route.
    #[error("ignored an unrelated loopback request")]
    UnrelatedCallback,
    /// The callback request was invalid HTTP.
    #[error("malformed OAuth loopback callback")]
    MalformedCallback,
    /// The callback request exceeded its fixed bound.
    #[error("OAuth loopback callback exceeded {MAX_CALLBACK_REQUEST_BYTES} bytes")]
    CallbackTooLarge,
    /// The callback query was not a valid authorization response.
    #[error("invalid OAuth loopback callback parameters: {0}")]
    DecodeCallback(serde_html_form::de::Error),
    /// No valid callback arrived within the login window.
    #[error("timed out waiting for the OAuth loopback callback")]
    CallbackTimeout,
    /// Secure credential storage failed.
    #[error("secure credential storage failed: {0}")]
    Store(String),
}

#[derive(Debug, thiserror::Error)]
enum StoreError {
    #[cfg(any(target_os = "macos", target_os = "windows"))]
    #[error("OS credential store failed: {0}")]
    Keyring(keyring::Error),
    #[error("failed to encode OAuth credential: {0}")]
    Encode(serde_json::Error),
    #[error("failed to decode OAuth credential: {0}")]
    Decode(serde_json::Error),
    #[error("credential-store worker failed: {0}")]
    Join(tokio::task::JoinError),
    #[cfg(not(any(target_os = "macos", target_os = "windows")))]
    #[error("no persistent platform credential store is compiled")]
    UnsupportedPlatform,
}

impl From<StoreError> for NativeAuthError {
    fn from(error: StoreError) -> Self {
        Self::Store(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Mutex;

    #[derive(Clone, Default)]
    struct MemoryVault {
        values: Arc<Mutex<HashMap<String, Vec<u8>>>>,
    }

    impl SecretVault for MemoryVault {
        fn get(&self, key: &str) -> Result<Option<Vec<u8>>, StoreError> {
            Ok(self.values.lock().unwrap().get(key).cloned())
        }

        fn set(&self, key: &str, secret: &[u8]) -> Result<(), StoreError> {
            self.values
                .lock()
                .unwrap()
                .insert(key.to_owned(), secret.to_vec());
            Ok(())
        }

        fn delete(&self, key: &str) -> Result<(), StoreError> {
            self.values.lock().unwrap().remove(key);
            Ok(())
        }
    }

    fn dpop_key_json() -> serde_json::Value {
        serde_json::json!({
                "kty": "EC",
                "crv": "P-256",
                "x": "NIRNgPVAwnVNzN5g2Ik2IMghWcjnBOGo9B-lKXSSXFs",
                "y": "iWF-Of43XoSTZxcadO9KWdPTjiCoviSztYw7aMtZZMc",
                "d": "9MuCYfKK4hf95p_VRj6cxKJwORTgvEU3vynfmSgFH2M"
        })
    }

    fn session() -> Session {
        serde_json::from_value(serde_json::json!({
            "dpop_key": dpop_key_json(),
            "token_set": {
                "iss": "https://pds.example",
                "sub": "did:plc:alice",
                "aud": "https://pds.example",
                "access_token": "access-secret",
                "refresh_token": "refresh-secret",
                "token_type": "DPoP",
                "expires_at": null,
                "scope": "atproto transition:generic"
            }
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn session_store_round_trips_and_indexes_without_repo_config() {
        let vault = MemoryVault::default();
        let stores = CredentialStores::new(vault.clone());
        let did = parse_did("did:plc:alice").unwrap();

        Store::<Did, Session>::set(&stores, did.clone(), session())
            .await
            .unwrap();
        stores
            .set_session_redirect(&did, "http://127.0.0.1:12345/callback")
            .await
            .unwrap();

        assert!(
            Store::<Did, Session>::get(&stores, &did)
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(stores.accounts().await.unwrap(), ["did:plc:alice"]);
        assert_eq!(
            stores.session_redirect(&did).await.unwrap().as_deref(),
            Some("http://127.0.0.1:12345/callback")
        );
        assert!(vault.values.lock().unwrap().keys().all(|key| {
            key.starts_with(SESSION_PREFIX)
                || key.starts_with(SESSION_REDIRECT_PREFIX)
                || key == ACCOUNT_INDEX_KEY
        }));

        Store::<Did, Session>::del(&stores, &did).await.unwrap();
        assert!(stores.accounts().await.unwrap().is_empty());
        assert!(stores.session_redirect(&did).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn oauth_state_is_one_time_in_the_secure_store() {
        let stores = CredentialStores::new(MemoryVault::default());
        let state = "random-state".to_owned();
        let value = InternalStateData {
            iss: "https://issuer.example".to_owned(),
            dpop_key: serde_json::from_value(dpop_key_json()).unwrap(),
            verifier: "pkce-verifier".to_owned(),
            app_state: None,
        };
        Store::<String, InternalStateData>::set(&stores, state.clone(), value.clone())
            .await
            .unwrap();
        assert_eq!(
            Store::<String, InternalStateData>::get(&stores, &state)
                .await
                .unwrap(),
            Some(value)
        );

        Store::<String, InternalStateData>::del(&stores, &state)
            .await
            .unwrap();
        assert!(
            Store::<String, InternalStateData>::get(&stores, &state)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn callback_boundary_accepts_only_expected_get_route() {
        let listener = LoopbackCallback::bind().await.unwrap();
        let address = listener.listener.local_addr().unwrap();
        let sender = tokio::spawn(async move {
            let mut stream = TcpStream::connect(address).await.unwrap();
            stream
                .write_all(
                    b"GET /callback?code=abc&state=state-1&iss=https%3A%2F%2Fissuer.example \
                      HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
                )
                .await
                .unwrap();
        });

        let mut callback = listener.receive().await.unwrap();
        callback.success().await.unwrap();
        sender.await.unwrap();
        assert_eq!(callback.params.code, "abc");
        assert_eq!(callback.params.state.as_deref(), Some("state-1"));
        assert_eq!(
            callback.params.iss.as_deref(),
            Some("https://issuer.example")
        );
    }

    #[test]
    fn service_auth_token_debug_is_redacted() {
        let token = ServiceAuthToken("super-secret".to_owned());
        assert_eq!(format!("{token:?}"), "ServiceAuthToken([REDACTED])");
        assert_eq!(token.expose_secret(), "super-secret");
    }
}
