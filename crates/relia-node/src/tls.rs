//! Optional TLS listener support for the edge/access server.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use axum::serve::Listener;
use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
use rustls::ServerConfig;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio::time::{timeout_at, Instant};
use tokio_rustls::server::TlsStream;
use tokio_rustls::TlsAcceptor;

use crate::error::NodeError;

const MAX_HANDSHAKES: usize = 64;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
type Handshake = Option<(TlsStream<TcpStream>, SocketAddr)>;

/// Load PEM certificate chain and private key into a rustls server config.
#[allow(deprecated)]
pub fn load_server_config(
    cert_path: &Path,
    key_path: &Path,
) -> Result<Arc<ServerConfig>, NodeError> {
    let certs: Vec<_> = CertificateDer::pem_file_iter(cert_path)
        .map_err(|e| NodeError::Tls(format!("certificate open: {e}")))?
        .collect::<Result<_, _>>()
        .map_err(|e| NodeError::Tls(format!("certificate parse: {e}")))?;
    if certs.is_empty() {
        return Err(NodeError::Tls(
            "certificate file contains no certificates".into(),
        ));
    }
    let key = PrivateKeyDer::from_pem_file(key_path)
        .map_err(|e| NodeError::Tls(format!("private key parse: {e}")))?;
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| NodeError::Tls(format!("tls protocol config: {e}")))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| NodeError::Tls(format!("tls certificate config: {e}")))?;
    Ok(Arc::new(config))
}

/// Terminates TLS with at most 64 in-flight handshakes, each with a 10-second deadline.
/// Dropping the listener cancels pending handshakes.
pub struct TlsListener {
    inner: TcpListener,
    acceptor: TlsAcceptor,
    handshakes: JoinSet<Handshake>,
}

impl std::fmt::Debug for TlsListener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TlsListener").finish()
    }
}

impl TlsListener {
    /// Wrap a bound TCP listener with a rustls acceptor.
    pub fn new(inner: TcpListener, config: Arc<ServerConfig>) -> Self {
        Self {
            inner,
            acceptor: TlsAcceptor::from(config),
            handshakes: JoinSet::new(),
        }
    }
}

impl Listener for TlsListener {
    type Io = TlsStream<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            tokio::select! {
                result = self.handshakes.join_next(), if !self.handshakes.is_empty() => {
                    if let Some(Ok(Some(connection))) = result {
                        return connection;
                    }
                }
                (stream, addr) = Listener::accept(&mut self.inner), if self.handshakes.len() < MAX_HANDSHAKES => {
                    let acceptor = self.acceptor.clone();
                    let deadline = Instant::now() + HANDSHAKE_TIMEOUT;
                    self.handshakes.spawn(async move {
                        match timeout_at(deadline, acceptor.accept(stream)).await {
                            Ok(Ok(stream)) => Some((stream, addr)),
                            Ok(Err(_)) | Err(_) => None,
                        }
                    });
                }
            }
        }
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        self.inner.local_addr()
    }
}
