//! smiddy: a small coding-agent harness. One binary runs both the terminal
//! client and the persistent local daemon that owns all work and history.

pub mod client;
pub mod config;
pub mod daemon;
pub mod dev;
pub mod hooks;
pub mod ids;
pub mod paths;
pub mod protocol;
pub mod providers;
pub mod replay;
pub mod session;
pub mod store;
