//! `il-node`: Ironledger replicated server runtime.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod metrics;
pub mod server;
pub mod transport;

pub use metrics::NodeMetrics;
pub use server::{start_node, NodeConfig, PeerSpec, RunningNode};
