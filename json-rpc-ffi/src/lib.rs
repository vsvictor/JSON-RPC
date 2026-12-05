//! Foreign function facade.
//!
//! [`FfiClient::call`] returns the JSON value of a terminal success.

uniffi::setup_scaffolding!();

mod bind;
mod client;
mod listen;

pub use bind::{
    BindingError, BoundClient, connect_amqp, connect_coap, connect_dccp, connect_http1,
    connect_http3, connect_mqtt, connect_quic, connect_rtp, connect_rudp, connect_sctp,
    connect_srt, connect_tcp, connect_tls, connect_udp, connect_udplite, connect_ws_amqp,
    connect_ws_coap, connect_ws_dccp, connect_ws_http1, connect_ws_http3, connect_ws_mqtt,
    connect_ws_quic, connect_ws_rtp, connect_ws_rudp, connect_ws_sctp, connect_ws_srt,
    connect_ws_tcp, connect_ws_tls, connect_ws_udp, connect_ws_udplite,
};
pub use client::{FfiClient, FfiError, SessionNotify, StreamHandler};

use json_rpc::MessageFlow;

/// Transports the facade can name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FfiTransportKind {
    /// HTTP/1 POST. A stream is JSON lines in one response body.
    Http1,
    /// Raw QUIC.
    Quic,
    /// Newline-framed TCP.
    Tcp,
    /// Newline-framed TLS.
    Tls,
    /// Project WebSocket envelope on TCP.
    WebSocketTcp,
    /// RFC 6455 on HTTP/1.
    WebSocketHttp1,
    /// RFC 6455 on TLS.
    WebSocketTls,
    /// Project WebSocket envelope on one QUIC stream.
    WebSocketQuic,
    /// RFC 6455 after an HTTP/3 extended CONNECT.
    WebSocketHttp3,
    /// One JSON document per libsrt message.
    Srt,
    /// Project WebSocket envelope on SRT.
    WebSocketSrt,
    /// One JSON document per SCTP user record.
    Sctp,
    /// Project WebSocket envelope on SCTP.
    WebSocketSctp,
    /// MQTT 3.1.1.
    Mqtt,
    /// AMQP 0-9-1.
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
    /// HTTP/3 POST. A stream is JSON lines in one response body.
    Http3,
    /// CoAP POST. A stream keeps one token. Later frames are confirmable.
    Coap,
    /// One `WSU2` frame inside a CoAP payload. A stream keeps one token.
    WebSocketCoap,
}

/// Capability set carried by [`FfiTransportKind`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TransportCapabilitySet {
    /// How many JSON documents one call may carry.
    pub message_flow: MessageFlow,
}

impl FfiTransportKind {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_names_are_ordered_or_unordered_duplex() {
        assert_eq!(
            FfiTransportKind::Http1.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            FfiTransportKind::Quic.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            FfiTransportKind::Tcp.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            FfiTransportKind::Tls.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            FfiTransportKind::WebSocketTcp.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            FfiTransportKind::WebSocketHttp1.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            FfiTransportKind::WebSocketTls.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            FfiTransportKind::WebSocketQuic.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            FfiTransportKind::WebSocketHttp3.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            FfiTransportKind::Srt.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            FfiTransportKind::WebSocketSrt.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            FfiTransportKind::Sctp.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            FfiTransportKind::WebSocketSctp.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            FfiTransportKind::Mqtt.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            FfiTransportKind::Amqp.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            FfiTransportKind::WebSocketMqtt.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            FfiTransportKind::WebSocketAmqp.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            FfiTransportKind::Udp.capabilities().message_flow,
            MessageFlow::UnorderedDuplex
        );
        assert_eq!(
            FfiTransportKind::Rtp.capabilities().message_flow,
            MessageFlow::UnorderedDuplex
        );
        assert_eq!(
            FfiTransportKind::Rudp.capabilities().message_flow,
            MessageFlow::UnorderedDuplex
        );
        assert_eq!(
            FfiTransportKind::UdpLite.capabilities().message_flow,
            MessageFlow::UnorderedDuplex
        );
        assert_eq!(
            FfiTransportKind::Dccp.capabilities().message_flow,
            MessageFlow::UnorderedDuplex
        );
        assert_eq!(
            FfiTransportKind::WebSocketUdp.capabilities().message_flow,
            MessageFlow::UnorderedDuplex
        );
        assert_eq!(
            FfiTransportKind::WebSocketRtp.capabilities().message_flow,
            MessageFlow::UnorderedDuplex
        );
        assert_eq!(
            FfiTransportKind::WebSocketRudp.capabilities().message_flow,
            MessageFlow::UnorderedDuplex
        );
        assert_eq!(
            FfiTransportKind::WebSocketUdpLite
                .capabilities()
                .message_flow,
            MessageFlow::UnorderedDuplex
        );
        assert_eq!(
            FfiTransportKind::WebSocketDccp.capabilities().message_flow,
            MessageFlow::UnorderedDuplex
        );
        assert_eq!(
            FfiTransportKind::Http3.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            FfiTransportKind::Coap.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
        assert_eq!(
            FfiTransportKind::WebSocketCoap.capabilities().message_flow,
            MessageFlow::OrderedDuplex
        );
    }

    /// One name for both enums. The flow comes from `docs/TRANSPORTS.md`.
    macro_rules! catalog_kinds {
        ($($variant:ident => $name:literal),* $(,)?) => {
            fn ffi_kind(name: &str) -> Option<FfiTransportKind> {
                match name {
                    $($name => Some(FfiTransportKind::$variant),)*
                    _ => None,
                }
            }

            fn runtime_kind(name: &str) -> Option<json_rpc::TransportKind> {
                match name {
                    $($name => Some(json_rpc::TransportKind::$variant),)*
                    _ => None,
                }
            }

            fn each_ffi() -> [FfiTransportKind; 30] {
                [$(FfiTransportKind::$variant),*]
            }

            fn each_runtime() -> [json_rpc::TransportKind; 30] {
                [$(json_rpc::TransportKind::$variant),*]
            }

            fn ffi_table_name(kind: FfiTransportKind) -> &'static str {
                match kind {
                    $(FfiTransportKind::$variant => $name,)*
                }
            }

            fn runtime_table_name(kind: json_rpc::TransportKind) -> &'static str {
                match kind {
                    $(json_rpc::TransportKind::$variant => $name,)*
                }
            }
        };
    }

    catalog_kinds! {
        Quic => "quic",
        Tcp => "tcp",
        Tls => "tls",
        WebSocketTcp => "ws-tcp",
        WebSocketHttp1 => "ws-http1",
        WebSocketTls => "ws-tls",
        WebSocketQuic => "ws-quic",
        WebSocketHttp3 => "ws-http3",
        Srt => "srt",
        WebSocketSrt => "ws-srt",
        Sctp => "sctp",
        WebSocketSctp => "ws-sctp",
        Mqtt => "mqtt",
        Amqp => "amqp",
        WebSocketMqtt => "ws-mqtt",
        WebSocketAmqp => "ws-amqp",
        Http1 => "http1",
        Http3 => "http3",
        Coap => "coap",
        WebSocketCoap => "ws-coap",
        Udp => "udp",
        Rtp => "rtp",
        Rudp => "rudp",
        UdpLite => "udplite",
        Dccp => "dccp",
        WebSocketUdp => "ws-udp",
        WebSocketRtp => "ws-rtp",
        WebSocketRudp => "ws-rudp",
        WebSocketUdpLite => "ws-udplite",
        WebSocketDccp => "ws-dccp",
    }

    fn catalog_rows() -> Vec<(&'static str, MessageFlow)> {
        let text = include_str!("../../docs/TRANSPORTS.md");
        let mut lines = text.lines();
        let header = lines
            .find(|line| line.starts_with('|') && line.contains("MessageFlow"))
            .expect("catalog header");
        assert!(header.contains("MessageFlow"));
        let separator = lines.next().expect("catalog separator");
        assert!(separator.contains("---"));
        let mut rows = Vec::new();
        for line in lines {
            if !line.starts_with('|') {
                break;
            }
            let mut cells = line.split('|').filter(|cell| !cell.trim().is_empty());
            let name = cells.next().expect("name").trim().trim_matches('`');
            let flow_cell = cells.next().expect("flow").trim().trim_matches('`');
            let flow = match flow_cell {
                "OrderedDuplex" => MessageFlow::OrderedDuplex,
                "UnorderedDuplex" => MessageFlow::UnorderedDuplex,
                "Unary" => panic!("Unary is not a catalog flow: {name}"),
                other => panic!("unknown flow {other} for {name}"),
            };
            rows.push((name, flow));
        }
        rows
    }

    #[test]
    fn catalog_matches_transports_md() {
        let rows = catalog_rows();
        assert_eq!(rows.len(), 30);
        let mut seen_ffi = Vec::new();
        let mut seen_runtime = Vec::new();
        for (name, flow) in &rows {
            let ffi = ffi_kind(name).unwrap_or_else(|| panic!("no ffi kind {name}"));
            let runtime = runtime_kind(name).unwrap_or_else(|| panic!("no runtime kind {name}"));
            assert_eq!(ffi.capabilities().message_flow, *flow, "{name}");
            assert_eq!(runtime.capabilities().message_flow, *flow, "{name}");
            assert_ne!(*flow, MessageFlow::Unary, "{name}");
            assert_ne!(ffi.capabilities().message_flow, MessageFlow::Unary, "{name}");
            assert_ne!(
                runtime.capabilities().message_flow,
                MessageFlow::Unary,
                "{name}"
            );
            assert!(!seen_ffi.contains(&ffi), "duplicate ffi {name}");
            assert!(!seen_runtime.contains(&runtime), "duplicate runtime {name}");
            seen_ffi.push(ffi);
            seen_runtime.push(runtime);
        }
        assert_eq!(seen_ffi.len(), each_ffi().len());
        assert_eq!(seen_runtime.len(), each_runtime().len());
        for kind in each_ffi() {
            assert!(
                seen_ffi.contains(&kind),
                "ffi missing {}",
                ffi_table_name(kind)
            );
        }
        for kind in each_runtime() {
            assert!(
                seen_runtime.contains(&kind),
                "runtime missing {}",
                runtime_table_name(kind)
            );
        }
    }
}
