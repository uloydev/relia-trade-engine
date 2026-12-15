//! Test harness helpers: deterministic state hashing, replay, and fake clocks.

use std::cell::Cell;

use relia_core::{apply_command, Clock, CommandEnvelope, EventEnvelope, State};
use relia_types::Timestamp;

/// Canonical serialized bytes of engine state.
pub fn snapshot_bytes(state: &State) -> Vec<u8> {
    postcard::to_allocvec(state).expect("state serialization is infallible for postcard")
}

/// Restore state from snapshot bytes.
pub fn restore_bytes(bytes: &[u8]) -> Result<State, String> {
    postcard::from_bytes(bytes).map_err(|e| e.to_string())
}

/// Deterministic state hash: BLAKE3 over canonical postcard bytes.
pub fn state_hash(state: &State) -> String {
    let bytes = snapshot_bytes(state);
    format!("blake3:{}", blake3::hash(&bytes).to_hex())
}

/// One recorded command input with its clock time and Raft term.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Step {
    pub command: CommandEnvelope,
    pub ts_micros: u64,
    pub term: u64,
}

/// Apply a command stream to state and return state plus derived events.
pub fn apply_stream(initial: &State, steps: &[Step]) -> (State, Vec<EventEnvelope>) {
    let mut state = initial.clone();
    let mut events = Vec::new();
    for step in steps {
        let outcome = apply_command(
            &mut state,
            &step.command,
            Timestamp::from_micros(step.ts_micros),
            step.term,
        );
        events.extend(outcome.events);
    }
    (state, events)
}

/// Replay a command stream from a starting state (for live/replay hash equality).
pub fn replay(initial: &State, steps: &[Step]) -> State {
    apply_stream(initial, steps).0
}

/// Replay from a mid-stream snapshot plus tail and check hash equality with full replay.
pub fn snapshot_tail_replay(initial: &State, steps: &[Step], split: usize) -> (String, String) {
    let split = split.min(steps.len());
    let (live_state, _) = apply_stream(initial, steps);
    let full_hash = state_hash(&live_state);

    let (head_state, _) = apply_stream(initial, &steps[..split]);
    let snapshot = snapshot_bytes(&head_state);
    let restored = restore_bytes(&snapshot).expect("snapshot round trip");
    let tail_state = replay(&restored, &steps[split..]);
    let tail_hash = state_hash(&tail_state);
    (full_hash, tail_hash)
}

/// Mutable fake clock for tests; time never advances by itself.
#[derive(Debug)]
pub struct FakeClock {
    micros: Cell<u64>,
}

impl FakeClock {
    /// Start at zero.
    pub fn new() -> Self {
        Self {
            micros: Cell::new(0),
        }
    }

    /// Start at a specific microsecond timestamp.
    pub fn at(micros: u64) -> Self {
        Self {
            micros: Cell::new(micros),
        }
    }

    /// Advance by `delta` microseconds.
    pub fn advance(&self, delta: u64) {
        self.micros.set(self.micros.get().saturating_add(delta));
    }
}

impl Default for FakeClock {
    fn default() -> Self {
        Self::new()
    }
}

impl Clock for FakeClock {
    fn now_micros(&self) -> Timestamp {
        Timestamp::from_micros(self.micros.get())
    }
}

/// Reference netting model: signed position quantity after a signed fill.
pub fn net_qty_after(old_qty: i64, signed_fill: i64) -> i64 {
    old_qty.saturating_add(signed_fill)
}
