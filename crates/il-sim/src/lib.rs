//! `il-sim`: Deterministic simulation testing harness for Ironledger.
//!
//! Runs an entire multi-node Raft + LSM + Double-Entry Ledger cluster on a
//! single thread with a seeded RNG, virtual clock, fault-injecting [`SimDisk`],
//! and packet-dropping/partitioning [`FakeNetwork`].

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod disk;
pub mod network;
pub mod sim;

pub use disk::{DiskFaultConfig, SimDisk, SimFile};
pub use network::{FakeNetwork, NetworkFaultConfig, Packet};
pub use sim::{
    run_simulation, shrink_failing_seed, sweep_seeds, SimConfig, SimReport, SimViolation,
    SweepResult,
};
