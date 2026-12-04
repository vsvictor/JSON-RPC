//! Dispatcher orchestration and health.

mod listen;
mod multi;

pub use json_rpc_datagram::srt_unavailable;
pub use json_rpc_iot::{AmqpConfig, MqttConfig};
pub use listen::{
    ListenError, ListenHandle, ListenPlan, PreparedCrypto, listen, listen_with_events, prepare_pem,
};
pub use multi::{HealthHandle, TransportCapabilitySet, TransportKind};
