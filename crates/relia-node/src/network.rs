//! Raft RPC network over length-prefixed postcard TCP connections.
//!
//! Single-voter nodes use an empty peer map and never open remote connections. Multi-voter
//! clusters configure `NodeConfig::raft_listen_addr` and `NodeConfig::raft_peers`; each node starts
//! a small TCP server that dispatches openraft RPCs to its local `Raft` handle.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use openraft::error::{InstallSnapshotError, RPCError, RaftError, Unreachable};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use openraft::{BasicNode, Raft};
use relia_store::diagnostics::{Stage, Timer};
use relia_store::ReliaRaftConfig;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

#[cfg(all(feature = "segmented-fixture", target_os = "linux"))]
pub mod recovery;

const MAX_RPC_FRAME_BYTES: usize = 64 * 1024 * 1024;
const RPC_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, Serialize, Deserialize)]
enum RpcRequest {
    Vote(VoteRequest<u64>),
    AppendEntries(AppendEntriesRequest<ReliaRaftConfig>),
    InstallSnapshot(InstallSnapshotRequest<ReliaRaftConfig>),
}

#[derive(Debug, Serialize, Deserialize)]
enum RpcResponse {
    Vote(Result<VoteResponse<u64>, RaftError<u64>>),
    AppendEntries(Result<AppendEntriesResponse<u64>, RaftError<u64>>),
    InstallSnapshot(Result<InstallSnapshotResponse<u64>, RaftError<u64, InstallSnapshotError>>),
}

async fn write_frame<T: Serialize>(stream: &mut TcpStream, value: &T) -> std::io::Result<()> {
    let bytes = postcard::to_allocvec(value)
        .map_err(|e| std::io::Error::other(format!("rpc encode: {e}")))?;
    let len =
        u32::try_from(bytes.len()).map_err(|_| std::io::Error::other("rpc frame too large"))?;
    if bytes.len() > MAX_RPC_FRAME_BYTES {
        return Err(std::io::Error::other("rpc frame too large"));
    }
    stream.write_all(&len.to_le_bytes()).await?;
    stream.write_all(&bytes).await?;
    stream.flush().await
}

async fn read_frame<T: for<'de> Deserialize<'de>>(stream: &mut TcpStream) -> std::io::Result<T> {
    let len = stream.read_u32_le().await?;
    read_frame_body(stream, len).await
}

async fn read_frame_body<T: for<'de> Deserialize<'de>>(
    stream: &mut TcpStream,
    len: u32,
) -> std::io::Result<T> {
    let len = len as usize;
    if len > MAX_RPC_FRAME_BYTES {
        return Err(std::io::Error::other("rpc frame too large"));
    }
    let mut bytes = vec![0u8; len];
    stream.read_exact(&mut bytes).await?;
    postcard::from_bytes(&bytes).map_err(|e| std::io::Error::other(format!("rpc decode: {e}")))
}

async fn handle_request(raft: &Raft<ReliaRaftConfig>, request: RpcRequest) -> RpcResponse {
    match request {
        RpcRequest::Vote(rpc) => RpcResponse::Vote(raft.vote(rpc).await),
        RpcRequest::AppendEntries(rpc) => {
            RpcResponse::AppendEntries(raft.append_entries(rpc).await)
        }
        RpcRequest::InstallSnapshot(rpc) => {
            RpcResponse::InstallSnapshot(raft.install_snapshot(rpc).await)
        }
    }
}

async fn serve_frame(
    mut stream: TcpStream,
    len: u32,
    raft: Raft<ReliaRaftConfig>,
) -> std::io::Result<()> {
    let request = read_frame_body(&mut stream, len).await?;
    let response = handle_request(&raft, request).await;
    write_frame(&mut stream, &response).await
}

/// Serve Raft RPCs on an already-bound listener until shutdown is signalled.
pub async fn serve_raft_rpc(
    listener: TcpListener,
    raft: Raft<ReliaRaftConfig>,
    shutdown: oneshot::Receiver<()>,
) {
    serve_connections(listener, shutdown, move |stream, len| {
        serve_frame(stream, len, raft.clone())
    })
    .await;
}

async fn serve_connections<F, Fut>(
    listener: TcpListener,
    mut shutdown: oneshot::Receiver<()>,
    handle: F,
) where
    F: Fn(TcpStream, u32) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = std::io::Result<()>> + Send,
{
    let mut connections = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            _ = &mut shutdown => break,
            _ = connections.join_next(), if !connections.is_empty() => {},
            accepted = listener.accept(), if connections.len() < 32 => {
                match accepted {
                    Ok((stream, _)) => {
                        let handle = handle.clone();
                        connections.spawn(async move {
                            let mut stream = stream;
                            let _ = tokio::time::timeout(RPC_TIMEOUT, async move {
                                let len = stream.read_u32_le().await?;
                                handle(stream, len).await
                            }).await;
                        });
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "Raft RPC accept failed");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
            }
        }
    }
    connections.shutdown().await;
}

/// TCP-backed Raft network factory.
#[derive(Debug, Clone, Default)]
pub struct TcpRaftNetworkFactory {
    peers: BTreeMap<u64, String>,
    rpc_calls: Arc<AtomicU64>,
}

impl TcpRaftNetworkFactory {
    /// Create a factory with a static node-id to address map.
    pub fn new(peers: BTreeMap<u64, String>) -> Self {
        Self {
            peers,
            rpc_calls: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Shared counter of remote RPC attempts.
    pub fn rpc_calls(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.rpc_calls)
    }
}

impl RaftNetworkFactory<ReliaRaftConfig> for TcpRaftNetworkFactory {
    type Network = TcpRaftNetwork;

    async fn new_client(&mut self, target: u64, node: &BasicNode) -> Self::Network {
        let addr = if node.addr.is_empty() {
            self.peers.get(&target).cloned().unwrap_or_default()
        } else {
            node.addr.clone()
        };
        TcpRaftNetwork {
            target,
            addr,
            rpc_calls: Arc::clone(&self.rpc_calls),
        }
    }
}

/// One-shot TCP Raft network handle for a target peer.
#[derive(Debug, Clone)]
pub struct TcpRaftNetwork {
    target: u64,
    addr: String,
    rpc_calls: Arc<AtomicU64>,
}

impl TcpRaftNetwork {
    async fn call(&self, request: RpcRequest) -> Result<RpcResponse, std::io::Error> {
        self.rpc_calls.fetch_add(1, Ordering::Relaxed);
        if self.addr.trim().is_empty() {
            return Err(std::io::Error::other(format!(
                "no address configured for raft peer {}",
                self.target
            )));
        }
        let addr = self.addr.clone();
        let fut = async move {
            // Heartbeats have no data entry to correlate with a writer batch.
            let batch = match &request {
                RpcRequest::AppendEntries(rpc) => rpc
                    .entries
                    .last()
                    .map(|entry| (entry.log_id, rpc.entries.len())),
                _ => None,
            };
            let mut stream = {
                let _scope =
                    batch.map(|(id, count)| Timer::scope(Stage::RaftConnect, Some(id), count));
                TcpStream::connect(&addr).await?
            };
            let _scope =
                batch.map(|(id, count)| Timer::scope(Stage::RaftAppendRpc, Some(id), count));
            write_frame(&mut stream, &request).await?;
            read_frame::<RpcResponse>(&mut stream).await
        };
        tokio::time::timeout(RPC_TIMEOUT, fut)
            .await
            .unwrap_or_else(|_| Err(std::io::Error::other("rpc timeout")))
    }
}

impl RaftNetwork<ReliaRaftConfig> for TcpRaftNetwork {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<ReliaRaftConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        match self.call(RpcRequest::AppendEntries(rpc)).await {
            Ok(RpcResponse::AppendEntries(result)) => result.map_err(|err| {
                RPCError::RemoteError(openraft::error::RemoteError::new(self.target, err))
            }),
            Ok(other) => Err(RPCError::Unreachable(Unreachable::new(
                &std::io::Error::other(format!("unexpected raft rpc response: {other:?}")),
            ))),
            Err(err) => Err(RPCError::Unreachable(Unreachable::new(&err))),
        }
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<ReliaRaftConfig>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<u64>,
        RPCError<u64, BasicNode, RaftError<u64, InstallSnapshotError>>,
    > {
        match self.call(RpcRequest::InstallSnapshot(rpc)).await {
            Ok(RpcResponse::InstallSnapshot(result)) => result.map_err(|err| {
                RPCError::RemoteError(openraft::error::RemoteError::new(self.target, err))
            }),
            Ok(other) => Err(RPCError::Unreachable(Unreachable::new(
                &std::io::Error::other(format!("unexpected raft rpc response: {other:?}")),
            ))),
            Err(err) => Err(RPCError::Unreachable(Unreachable::new(&err))),
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<u64>,
        _option: RPCOption,
    ) -> Result<VoteResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        match self.call(RpcRequest::Vote(rpc)).await {
            Ok(RpcResponse::Vote(result)) => result.map_err(|err| {
                RPCError::RemoteError(openraft::error::RemoteError::new(self.target, err))
            }),
            Ok(other) => Err(RPCError::Unreachable(Unreachable::new(
                &std::io::Error::other(format!("unexpected raft rpc response: {other:?}")),
            ))),
            Err(err) => Err(RPCError::Unreachable(Unreachable::new(&err))),
        }
    }
}
