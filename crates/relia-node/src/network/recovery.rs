//! Startup fence for mutually trusted voters of one isolated fixture. Loopback is not
//! authentication: the caller must exclude unrelated processes and peer-address reuse.

use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use openraft::error::RaftError;
use openraft::storage::RaftLogStorage;
use openraft::{LogId, Raft};
use relia_store::ReliaRaftConfig;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

use super::{read_frame_body, serve_connections, serve_frame, write_frame, RPC_TIMEOUT};

// Not a valid legacy frame length. Both peers must explicitly select the fixture protocol.
const FENCE_V1: u32 = u32::from_le_bytes(*b"RRF1");
const RETRY: Duration = Duration::from_millis(50);
type Id = LogId<u64>;

#[cfg(test)]
mod tests;

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

async fn applied_through<L: RaftLogStorage<ReliaRaftConfig>>(
    raft: &Raft<ReliaRaftConfig>,
    logs: &mut L,
    cut: Id,
) -> io::Result<bool> {
    let mut metrics = raft.metrics();
    let applied = loop {
        {
            let m = metrics.borrow_and_update();
            m.running_state
                .as_ref()
                .map_err(|e| io::Error::other(e.to_string()))?;
            if let Some(id) = m.last_applied.filter(|id| id.index >= cut.index) {
                break id;
            }
        }
        metrics.changed().await.map_err(io::Error::other)?;
    };

    // Metrics can skip indices. A larger index (or an Ord comparison) does not
    // establish the identity of the entry at the fence.
    let at_cut = if applied.index == cut.index {
        applied
    } else {
        let entries = logs
            .try_get_log_entries(cut.index..=cut.index)
            .await
            .map_err(io::Error::other)?;
        match entries.as_slice() {
            [entry] => entry.log_id,
            [] => match logs
                .get_log_state()
                .await
                .map_err(io::Error::other)?
                .last_purged_log_id
            {
                Some(purged) if purged.index > cut.index => return Ok(false), // request a newer fence
                Some(purged) if purged.index == cut.index => purged,
                _ => return Err(invalid(format!("missing applied recovery log {cut}"))),
            },
            _ => return Err(invalid("unexpected recovery log range")),
        }
    };
    if at_cut != cut {
        return Err(invalid(format!(
            "applied recovery log {at_cut} conflicts with {cut}"
        )));
    }
    Ok(true)
}

async fn leader_fence<L: RaftLogStorage<ReliaRaftConfig>>(
    raft: &Raft<ReliaRaftConfig>,
    logs: &mut L,
    leader: u64,
) -> io::Result<Option<Id>> {
    let tip = logs
        .get_log_state()
        .await
        .map_err(io::Error::other)?
        .last_log_id;
    let read = match raft.get_read_log_id().await {
        Ok((Some(read), _)) if read.leader_id.node_id == leader => read,
        Ok(_) | Err(RaftError::APIError(_)) => return Ok(None),
        Err(RaftError::Fatal(e)) => return Err(io::Error::other(e)),
    };

    // 0.9.26 can resume a committed vote and reuse the *first* log of that term
    // as its noop. After hint loss, max(noop, known committed) may predate an ACK.
    // An uncommitted tip is only a wait target; never replay or promote it here.
    let cut = match tip {
        Some(tip) if tip.index >= read.index && tip.leader_id != read.leader_id => return Ok(None),
        Some(tip) if tip.index > read.index => tip,
        _ => read,
    };
    Ok(applied_through(raft, logs, cut).await?.then_some(cut))
}

/// Serve Raft transport plus fresh fence requests on an isolated loopback fixture only.
/// Dropping/sending `shutdown` stops admission, cancels and joins connection handlers.
/// Raft itself (including work it already accepted) must be quiesced by the caller.
pub async fn serve_fixture_raft_rpc<L: RaftLogStorage<ReliaRaftConfig> + Clone>(
    listener: TcpListener,
    raft: Raft<ReliaRaftConfig>,
    logs: L,
    shutdown: oneshot::Receiver<()>,
) -> io::Result<()> {
    if !listener.local_addr()?.ip().is_loopback() {
        return Err(invalid("fixture Raft listener must be loopback"));
    }
    serve_connections(listener, shutdown, move |mut stream, len| {
        let raft = raft.clone();
        let mut logs = logs.clone();
        async move {
            if len != FENCE_V1 {
                return serve_frame(stream, len, raft).await;
            }
            let leader = stream.read_u64_le().await?;
            if raft.metrics().borrow().id != leader {
                return Err(invalid("wrong recovery peer"));
            }
            let proof = leader_fence(&raft, &mut logs, leader).await?;
            write_frame(&mut stream, &proof).await
        }
    })
    .await;
    Ok(())
}

async fn peer_fence(addr: SocketAddr, leader: u64) -> io::Result<Option<Id>> {
    let mut stream = TcpStream::connect(addr).await?;
    stream.write_u32_le(FENCE_V1).await?;
    stream.write_u64_le(leader).await?;
    let len = stream.read_u32_le().await?;
    if len > 32 {
        // Option tag and at most three u64 varints
        return Err(invalid("oversized recovery proof"));
    }
    let proof: Option<Id> = read_frame_body(&mut stream, len).await?;
    if proof.is_some_and(|id| id.leader_id.node_id != leader) {
        return Err(invalid("unexpected recovery proof leader"));
    }
    Ok(proof)
}

/// Call after starting Raft and its peer listener, before **any** seed, local read,
/// write, export, audit reconciliation or tick. `peers` must be the trusted static
/// node-ID/address map for this fixture, not addresses obtained from the network.
/// Returns a full LogId applied locally, not a lease for subsequent linearizable reads.
pub async fn wait_for_recovery_fence<L: RaftLogStorage<ReliaRaftConfig> + Clone>(
    raft: &Raft<ReliaRaftConfig>,
    logs: &L,
    peers: &BTreeMap<u64, String>,
    timeout: Duration,
) -> io::Result<Id> {
    let peers = peers
        .iter()
        .map(|(&id, addr)| {
            let address: SocketAddr = addr
                .parse()
                .map_err(|_| invalid("invalid fixture Raft address"))?;
            if !address.ip().is_loopback() {
                return Err(invalid("fixture Raft peers must be loopback"));
            }
            Ok((id, address))
        })
        .collect::<io::Result<BTreeMap<_, _>>>()?;
    let mut logs = logs.clone();
    tokio::time::timeout(timeout, async {
        loop {
            let (local, leader) = {
                let metrics = raft.metrics();
                let m = metrics.borrow();
                m.running_state
                    .as_ref()
                    .map_err(|e| io::Error::other(e.to_string()))?;
                (m.id, m.current_leader)
            };
            if let Some(leader) = leader {
                if leader == local {
                    if let Some(cut) = leader_fence(raft, &mut logs, local).await? {
                        return Ok(cut);
                    }
                } else if let Some(&addr) = peers.get(&leader) {
                    if let Ok(Ok(Some(cut))) =
                        tokio::time::timeout(RPC_TIMEOUT, peer_fence(addr, leader)).await
                    {
                        if applied_through(raft, &mut logs, cut).await? {
                            return Ok(cut);
                        }
                    }
                }
            }
            tokio::time::sleep(RETRY).await;
        }
    })
    .await
    .map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            "no locally applied quorum recovery fence",
        )
    })?
}
