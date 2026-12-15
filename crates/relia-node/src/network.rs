//! No-op Raft network for the single-voter node.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use openraft::error::{InstallSnapshotError, RPCError, RaftError, Unreachable};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use openraft::{BasicNode, Snapshot, Vote};
use relia_store::ReliaRaftConfig;

/// Factory that creates a network handle which never reaches a remote peer.
#[derive(Debug, Clone, Default)]
pub struct NoopRaftNetworkFactory {
    rpc_calls: Arc<AtomicU64>,
}

impl NoopRaftNetworkFactory {
    /// Shared counter of remote RPC attempts.
    pub fn rpc_calls(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.rpc_calls)
    }
}

impl RaftNetworkFactory<ReliaRaftConfig> for NoopRaftNetworkFactory {
    type Network = NoopRaftNetwork;

    async fn new_client(&mut self, target: u64, _node: &BasicNode) -> Self::Network {
        NoopRaftNetwork {
            target,
            rpc_calls: Arc::clone(&self.rpc_calls),
        }
    }
}

/// Single-voter network handle; every RPC fails as unavailable and is counted.
#[derive(Debug, Clone)]
pub struct NoopRaftNetwork {
    target: u64,
    rpc_calls: Arc<AtomicU64>,
}

impl NoopRaftNetwork {
    fn unavailable(&self) -> std::io::Error {
        self.rpc_calls.fetch_add(1, Ordering::Relaxed);
        std::io::Error::other(format!(
            "single-voter node has no remote peer {}",
            self.target
        ))
    }
}

impl RaftNetwork<ReliaRaftConfig> for NoopRaftNetwork {
    async fn append_entries(
        &mut self,
        _rpc: AppendEntriesRequest<ReliaRaftConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        Err(RPCError::Unreachable(Unreachable::new(&self.unavailable())))
    }

    async fn install_snapshot(
        &mut self,
        _rpc: InstallSnapshotRequest<ReliaRaftConfig>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<u64>,
        RPCError<u64, BasicNode, RaftError<u64, InstallSnapshotError>>,
    > {
        Err(RPCError::Unreachable(Unreachable::new(&self.unavailable())))
    }

    async fn vote(
        &mut self,
        _rpc: VoteRequest<u64>,
        _option: RPCOption,
    ) -> Result<VoteResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        Err(RPCError::Unreachable(Unreachable::new(&self.unavailable())))
    }

    async fn full_snapshot(
        &mut self,
        _vote: Vote<u64>,
        _snapshot: Snapshot<ReliaRaftConfig>,
        _cancel: impl std::future::Future<Output = openraft::error::ReplicationClosed>
            + openraft::OptionalSend
            + 'static,
        _option: RPCOption,
    ) -> Result<
        openraft::raft::SnapshotResponse<u64>,
        openraft::error::StreamingError<ReliaRaftConfig, openraft::error::Fatal<u64>>,
    > {
        Err(openraft::error::StreamingError::Unreachable(
            Unreachable::new(&self.unavailable()),
        ))
    }
}
