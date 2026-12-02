//! Backend assembly.
//!
//! [`BackendBuilder`] stores an address plan, PEM paths, and plugins. It does
//! not register a JSON-RPC method. `health`, `echo`, and `identify` are
//! absent. `rpc.list_methods` and `rpc.negotiate` stay on [`json_rpc_server::RpcServer`].

mod builder;

pub use builder::{Backend, BackendBuilder, BackendError};
