//! Engine command loop over an abstract event sink with an injected clock.

use relia_types::Timestamp;

use crate::apply::{apply_command, ApplyOutcome};
use crate::command::{CommandEnvelope, CommandResponse};
use crate::event::EventEnvelope;
use crate::state::State;

/// Injected clock. The core never reads a wall clock.
pub trait Clock {
    /// Current recorded time in microseconds.
    fn now_micros(&self) -> Timestamp;
}

/// Clock fixed at one timestamp (tests, replay, deterministic input).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FixedClock {
    micros: u64,
}

impl FixedClock {
    /// Clock fixed at `micros`.
    pub const fn new(micros: u64) -> Self {
        Self { micros }
    }
}

impl Clock for FixedClock {
    fn now_micros(&self) -> Timestamp {
        Timestamp::from_micros(self.micros)
    }
}

/// Sink for derived events (audit journal, projections, tests).
pub trait EventSink {
    /// Receive one derived event in apply order.
    fn emit(&mut self, event: &EventEnvelope);
}

/// In-memory sink that keeps every event for assertions and replay tests.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VecSink {
    pub events: Vec<EventEnvelope>,
}

impl VecSink {
    /// New empty sink.
    pub fn new() -> Self {
        Self::default()
    }
}

impl EventSink for VecSink {
    fn emit(&mut self, event: &EventEnvelope) {
        self.events.push(event.clone());
    }
}

/// Deterministic command loop: state + injected clock + event sink.
#[derive(Debug, Clone)]
pub struct Engine<C: Clock, S: EventSink> {
    state: State,
    clock: C,
    sink: S,
    term: u64,
}

impl<C: Clock, S: EventSink> Engine<C, S> {
    /// Construct an engine around initial state, clock, and sink.
    pub fn new(state: State, clock: C, sink: S) -> Self {
        Self {
            state,
            clock,
            sink,
            term: 0,
        }
    }

    /// Set the current Raft term stamped into derived events.
    pub fn set_term(&mut self, term: u64) {
        self.term = term;
    }

    /// Borrow current state.
    pub fn state(&self) -> &State {
        &self.state
    }

    /// Borrow the event sink.
    pub fn sink(&self) -> &S {
        &self.sink
    }

    /// Borrow the clock.
    pub fn clock(&self) -> &C {
        &self.clock
    }

    /// Apply one command at the clock time, emitting derived events to the sink.
    pub fn process_command(&mut self, envelope: &CommandEnvelope) -> CommandResponse {
        let ts = self.clock.now_micros();
        let ApplyOutcome { response, events } =
            apply_command(&mut self.state, envelope, ts, self.term);
        for event in &events {
            self.sink.emit(event);
        }
        response
    }
}
