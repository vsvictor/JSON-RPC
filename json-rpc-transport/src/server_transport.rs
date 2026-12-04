//! Transport-independent server contract.
//!
//! A transport frames bytes. JSON-RPC lives in the [`JsonRpcProtocol`]
//! implementation in `json-rpc-server`.

use std::{future::Future, pin::Pin};

use bytes::Bytes;

/// Future returned by [`JsonRpcProtocol::handle_message`].
pub type ProtocolFuture<'a> = Pin<Box<dyn Future<Output = Option<Bytes>> + Send + 'a>>;

/// One complete JSON-RPC message in, one response or silence out.
///
/// `None` means the message was a notification. The HTTP adapter turns that
/// into an empty body (204).
pub trait JsonRpcProtocol: Send + Sync + 'static {
    /// Stateless dispatch. Each call reads the dialect flag as it stands now.
    fn handle_message<'a>(&'a self, input: &'a [u8]) -> ProtocolFuture<'a>;

    /// Dispatch on a connection. A session opened earlier keeps the dialect
    /// set it captured in [`session_opened`](Self::session_opened).
    fn handle_message_with_context<'a>(
        &'a self,
        input: &'a [u8],
        context: &'a TransportContext,
    ) -> ProtocolFuture<'a> {
        let _ = context;
        self.handle_message(input)
    }

    /// Reserve one association. `None` refuses. The default holds no slot.
    ///
    /// A transport calls this immediately before [`session_opened`](Self::session_opened)
    /// of that same new association. Dropping the permit releases the slot.
    /// There is no second release.
    fn try_admit(&self) -> Option<crate::AssociationPermit> {
        Some(crate::AssociationPermit::vacant())
    }

    /// Captures the dialect flag for `context.connection_id`.
    ///
    /// A later change of that flag does not rewrite this session.
    fn session_opened(&self, context: &TransportContext) {
        let _ = context;
    }

    /// Drops the dialect snapshot for this connection.
    fn session_closed(&self, context: &TransportContext) {
        let _ = context;
    }

    /// Receives the association notification sender.
    ///
    /// `document` bytes are JSON, not a carrier frame. The default drops
    /// `sender`. A full queue refuses the caller. The oldest document stays.
    fn bind_notify(
        &self,
        context: &TransportContext,
        sender: tokio::sync::mpsc::Sender<Vec<u8>>,
    ) {
        let _ = (context, sender);
    }
}

/// Identity of one transport connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransportContext {
    /// Transport name, for example `"http1"`.
    pub transport: String,
    /// Stable id for this connection. Idempotency and dialect snapshots use it.
    pub connection_id: String,
}

/// Runtime limits for the dispatcher.
///
/// A struct literal has to name every field, or end with `..Default::default()`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServerLimits {
    /// Accepted associations for every listener of one server.
    ///
    /// Admission reads this budget. `handle_message` does not.
    pub max_connections: usize,
    /// In-flight calls, including notifications.
    pub max_concurrent_requests: usize,
    /// Frames one stream may emit. A later frame is `-32013`.
    pub max_stream_chunks: usize,
    /// Streams open at once. One more, including an `events.*` subscription, is refused.
    pub max_inflight_streams: usize,
    /// Largest batch this dispatcher will run.
    ///
    /// A longer batch is one `-32600` with `data.reason = "batch_too_large"`.
    /// No element runs.
    pub max_batch_items: usize,
}

impl Default for ServerLimits {
    fn default() -> Self {
        Self {
            max_connections: 4096,
            max_concurrent_requests: 1024,
            max_stream_chunks: 1024,
            max_inflight_streams: 64,
            max_batch_items: 128,
        }
    }
}
