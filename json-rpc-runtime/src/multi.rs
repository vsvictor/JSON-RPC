//! Health counters for transports this runtime can name.
//!
//! `Http1` and `Quic` stay as phase 5 left them. `Tcp`, `Tls`, and
//! `WebSocketTcp` are the ordered byte-stream carriers. `WebSocketHttp1`
//! and `WebSocketTls` are RFC 6455 after the reader and the writer split.
//! `WebSocketQuic` is the project envelope on one QUIC stream.
//! `WebSocketHttp3` is RFC 6455 after an HTTP/3 extended CONNECT.
//! `Srt` is one JSON document per libsrt message. `WebSocketSrt` is the
//! project envelope on that socket. `Sctp` is one JSON document per SCTP
//! user record. `WebSocketSctp` is the project envelope on that association.
//! `Mqtt` and `Amqp` are ordered broker clients. `WebSocketMqtt` and
//! `WebSocketAmqp` carry one `WSU2` frame in the broker body.
//! `Udp`, `Rtp`, `Rudp`, `UdpLite`, `Dccp`, and their `WebSocket*` forms
//! are unordered. The datagram crate reassembles a 4.0 stream by `seq`.
//! `Http1` and `Http3` carry a stream as JSON lines in one response body.
//! `Coap` keeps one token, and later frames are confirmable. `WebSocketCoap`
//! keeps one token.

use std::sync::Arc;

use json_rpc_tcp::HttpHealthReport;
use json_rpc_transport::{MessageFlow, RuntimeMetrics};

/// Transports whose `message_flow` is known.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransportKind {
    /// HTTP/1 POST. A stream is JSON lines in one response body.
    Http1,
    /// Raw QUIC, one exchange per bidirectional stream.
    Quic,
    /// Newline-framed TCP. The reader and the writer are split.
    Tcp,
    /// Newline-framed TLS. The reader and the writer are split.
    Tls,
    /// Project WebSocket envelope on TCP. The reader and the writer are split.
    WebSocketTcp,
    /// RFC 6455 on HTTP/1. The reader and the writer are split.
    WebSocketHttp1,
    /// RFC 6455 on TLS. The reader and the writer are split.
    WebSocketTls,
    /// Project WebSocket envelope on one QUIC bidirectional stream.
    WebSocketQuic,
    /// RFC 6455 after an HTTP/3 extended CONNECT.
    WebSocketHttp3,
    /// One JSON document per libsrt message. The reader and the writer are split.
    Srt,
    /// Project WebSocket envelope on SRT. The reader and the writer are split.
    WebSocketSrt,
    /// One JSON document per SCTP user record. The reader and the writer are split.
    Sctp,
    /// Project WebSocket envelope on SCTP. The reader and the writer are split.
    WebSocketSctp,
    /// MQTT 3.1.1. One call keeps one correlation across its frames.
    Mqtt,
    /// AMQP 0-9-1. One call keeps one correlation across its frames.
    Amqp,
    /// One `WSU2` frame inside an MQTT payload.
    WebSocketMqtt,
    /// One `WSU2` frame as an AMQP body.
    WebSocketAmqp,
    /// `JRP2` datagrams. A 4.0 stream is reassembled by `seq`.
    Udp,
    /// RTP payload type 96. Transport control is an RTCP APP packet.
    Rtp,
    /// `RUDP` datagrams. A 4.0 stream is reassembled by `seq`.
    Rudp,
    /// UDP-Lite carrying the same `JRP2` datagram as `Udp`.
    UdpLite,
    /// DCCP. The datagram is the JSON document.
    Dccp,
    /// One `WSU2` frame inside a UDP datagram.
    WebSocketUdp,
    /// One `WSU2` frame inside an RTP payload.
    WebSocketRtp,
    /// One `WSU2` frame inside an `RUDP` datagram.
    WebSocketRudp,
    /// One `WSU2` frame inside a UDP-Lite datagram.
    WebSocketUdpLite,
    /// One `WSU2` frame inside a DCCP datagram.
    WebSocketDccp,
    /// HTTP/3 POST. One request stream per call. A stream is JSON lines in that body.
    Http3,
    /// CoAP POST. A stream keeps one token. Later frames are confirmable.
    Coap,
    /// Binary CoAP on WebSocket, subprotocol `coap`. A stream keeps one token.
    WebSocketCoap,
}

/// Capability set carried by [`TransportKind`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TransportCapabilitySet {
    /// How many JSON documents one call may carry.
    pub message_flow: MessageFlow,
}

impl TransportKind {
    /// Capabilities of this transport.
    pub fn capabilities(self) -> TransportCapabilitySet {
        match self {
            Self::Http1 => TransportCapabilitySet {
                message_flow: MessageFlow::OrderedDuplex,
            },
            Self::Quic => TransportCapabilitySet {
                message_flow: MessageFlow::OrderedDuplex,
            },
            Self::Tcp | Self::Tls | Self::WebSocketTcp => TransportCapabilitySet {
                message_flow: MessageFlow::OrderedDuplex,
            },
            Self::WebSocketHttp1 | Self::WebSocketTls => TransportCapabilitySet {
                message_flow: MessageFlow::OrderedDuplex,
            },
            Self::WebSocketQuic | Self::WebSocketHttp3 => TransportCapabilitySet {
                message_flow: MessageFlow::OrderedDuplex,
            },
            Self::Srt | Self::WebSocketSrt => TransportCapabilitySet {
                message_flow: MessageFlow::OrderedDuplex,
            },
            Self::Sctp | Self::WebSocketSctp => TransportCapabilitySet {
                message_flow: MessageFlow::OrderedDuplex,
            },
            Self::Mqtt | Self::Amqp | Self::WebSocketMqtt | Self::WebSocketAmqp => {
                TransportCapabilitySet {
                    message_flow: MessageFlow::OrderedDuplex,
                }
            }
            Self::Udp
            | Self::Rtp
            | Self::Rudp
            | Self::UdpLite
            | Self::Dccp
            | Self::WebSocketUdp
            | Self::WebSocketRtp
            | Self::WebSocketRudp
            | Self::WebSocketUdpLite
            | Self::WebSocketDccp => TransportCapabilitySet {
                message_flow: MessageFlow::UnorderedDuplex,
            },
            Self::Http3 => TransportCapabilitySet {
                message_flow: MessageFlow::OrderedDuplex,
            },
            Self::Coap | Self::WebSocketCoap => TransportCapabilitySet {
                message_flow: MessageFlow::OrderedDuplex,
            },
        }
    }
}

/// Reads [`RuntimeMetrics`] for a Prometheus exposition and a JSON object.
pub struct HealthHandle {
    metrics: Arc<RuntimeMetrics>,
}

impl HealthHandle {
    /// Counters exported by [`Self::prometheus`].
    pub fn new(metrics: Arc<RuntimeMetrics>) -> Self {
        Self { metrics }
    }

    /// Prometheus text for the stream counters.
    pub fn prometheus(&self) -> String {
        let snapshot = self.metrics.snapshot();
        format!(
            concat!(
                "# TYPE json_rpc_runtime_streams_opened counter\n",
                "json_rpc_runtime_streams_opened {}\n",
                "# TYPE json_rpc_runtime_streams_finished counter\n",
                "json_rpc_runtime_streams_finished {}\n",
                "# TYPE json_rpc_runtime_streams_cancelled counter\n",
                "json_rpc_runtime_streams_cancelled {}\n",
                "# TYPE json_rpc_runtime_protocol_acks counter\n",
                "json_rpc_runtime_protocol_acks {}\n",
            ),
            snapshot.streams_opened,
            snapshot.streams_finished,
            snapshot.streams_cancelled,
            snapshot.protocol_acks,
        )
    }

    /// JSON object of the same four counters.
    ///
    /// Keys have no `json_rpc_runtime_` prefix. The order is `streams_opened`,
    /// `streams_finished`, `streams_cancelled`, `protocol_acks`.
    pub fn json(&self) -> String {
        let snapshot = self.metrics.snapshot();
        format!(
            "{{\"streams_opened\":{},\"streams_finished\":{},\"streams_cancelled\":{},\"protocol_acks\":{}}}",
            snapshot.streams_opened,
            snapshot.streams_finished,
            snapshot.streams_cancelled,
            snapshot.protocol_acks,
        )
    }
}

impl HttpHealthReport for HealthHandle {
    fn prometheus(&self) -> String {
        HealthHandle::prometheus(self)
    }

    fn json(&self) -> String {
        HealthHandle::json(self)
    }
}

#[cfg(test)]
mod tests {
    use json_rpc_tcp::HttpHealthReport;
    use json_rpc_transport::RuntimeMetrics;

    use super::*;

    #[test]
    fn health_json_tracks_the_same_four_counters() {
        let metrics = Arc::new(RuntimeMetrics::new());
        let health = HealthHandle::new(Arc::clone(&metrics));
        assert_eq!(
            health.json(),
            r#"{"streams_opened":0,"streams_finished":0,"streams_cancelled":0,"protocol_acks":0}"#
        );
        assert_eq!(
            health.prometheus(),
            concat!(
                "# TYPE json_rpc_runtime_streams_opened counter\n",
                "json_rpc_runtime_streams_opened 0\n",
                "# TYPE json_rpc_runtime_streams_finished counter\n",
                "json_rpc_runtime_streams_finished 0\n",
                "# TYPE json_rpc_runtime_streams_cancelled counter\n",
                "json_rpc_runtime_streams_cancelled 0\n",
                "# TYPE json_rpc_runtime_protocol_acks counter\n",
                "json_rpc_runtime_protocol_acks 0\n",
            )
        );
        assert_eq!(HttpHealthReport::json(&health), health.json());
        assert_eq!(HttpHealthReport::prometheus(&health), health.prometheus());
        metrics.open_stream();
        assert_eq!(
            health.json(),
            r#"{"streams_opened":1,"streams_finished":0,"streams_cancelled":0,"protocol_acks":0}"#
        );
        assert_eq!(
            health.prometheus(),
            concat!(
                "# TYPE json_rpc_runtime_streams_opened counter\n",
                "json_rpc_runtime_streams_opened 1\n",
                "# TYPE json_rpc_runtime_streams_finished counter\n",
                "json_rpc_runtime_streams_finished 0\n",
                "# TYPE json_rpc_runtime_streams_cancelled counter\n",
                "json_rpc_runtime_streams_cancelled 0\n",
                "# TYPE json_rpc_runtime_protocol_acks counter\n",
                "json_rpc_runtime_protocol_acks 0\n",
            )
        );
        assert_eq!(HttpHealthReport::json(&health), health.json());
        assert_eq!(HttpHealthReport::prometheus(&health), health.prometheus());
    }

    #[test]
    fn catalog_names_are_ordered_or_unordered_duplex() {
        assert_eq!(
            TransportKind::Http1.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            TransportKind::Quic.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            TransportKind::Tcp.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            TransportKind::Tls.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            TransportKind::WebSocketTcp.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            TransportKind::WebSocketHttp1.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            TransportKind::WebSocketTls.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            TransportKind::WebSocketQuic.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            TransportKind::WebSocketHttp3.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            TransportKind::Srt.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            TransportKind::WebSocketSrt.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            TransportKind::Sctp.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            TransportKind::WebSocketSctp.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            TransportKind::Mqtt.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            TransportKind::Amqp.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            TransportKind::WebSocketMqtt.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            TransportKind::WebSocketAmqp.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            TransportKind::Udp.capabilities().message_flow,
            MessageFlow::UnorderedDuplex
        );
        assert_eq!(
            TransportKind::Rtp.capabilities().message_flow,
            MessageFlow::UnorderedDuplex
        );
        assert_eq!(
            TransportKind::Rudp.capabilities().message_flow,
            MessageFlow::UnorderedDuplex
        );
        assert_eq!(
            TransportKind::UdpLite.capabilities().message_flow,
            MessageFlow::UnorderedDuplex
        );
        assert_eq!(
            TransportKind::Dccp.capabilities().message_flow,
            MessageFlow::UnorderedDuplex
        );
        assert_eq!(
            TransportKind::WebSocketUdp.capabilities().message_flow,
            MessageFlow::UnorderedDuplex
        );
        assert_eq!(
            TransportKind::WebSocketRtp.capabilities().message_flow,
            MessageFlow::UnorderedDuplex
        );
        assert_eq!(
            TransportKind::WebSocketRudp.capabilities().message_flow,
            MessageFlow::UnorderedDuplex
        );
        assert_eq!(
            TransportKind::WebSocketUdpLite.capabilities().message_flow,
            MessageFlow::UnorderedDuplex
        );
        assert_eq!(
            TransportKind::WebSocketDccp.capabilities().message_flow,
            MessageFlow::UnorderedDuplex
        );
        assert_eq!(
            TransportKind::Http3.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            TransportKind::Coap.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            TransportKind::WebSocketCoap.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
    }
}
