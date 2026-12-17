//! IoT transport family.
//!
//! MQTT 3.1.1 and AMQP 0-9-1 clients. The linked MQTT client stays 3.1.1.
//! The caller path encodes CONNECT level 5 with Session Expiry Interval `0x11`,
//! a will (Will Flag, QoS, retain, topic, body, and optional Delay Interval `0x18`),
//! one AUTH frame (`0xF0`, reason `0x00`, `0x18`, or `0x19`, Authentication Method `0x15`),
//! Receive Maximum `0x21` from 1, and a pure quota that decreases on each call,
//! one QoS 0 PUBLISH with Topic Alias `0x23`,
//! and one SUBSCRIBE: `$share/` carries Subscription Identifier `0x0B` from 1,
//! and a filter without `$share/` carries no property,
//! one CONNECT with Request Response Information `0x19` and Response Information
//! `0x1A` as bytes `0` or `1`, and a pure session table: Clean Start 0 stores
//! `session_expiry_secs` and Clean Start 1 forgets the key,
//! and reads a CONNACK reason code. The linked AMQP client stays 0-9-1.
//! `connect_v1_with_config` writes header `AMQP` 0 1 0 0.
//! `connect_with_config` stays 0-9-1. `ws-amqp` stays one `WSU2` frame.
//! Feature `amqp1` encodes the protocol header and the open, begin, attach,
//! flow, transfer, disposition, detach, end, and close frames, and one data
//! section after the transfer list: constructor `0x75`, a uint32 length, and
//! the bytes. An empty body writes no section. One attach carries source
//! `0x28` and target `0x29` addresses, str8 or null `0x40`, after name,
//! handle, role, and two null settle modes. A list that does not fit in
//! list8 is list32 `0xd0`. A string that does not fit in str8 is str32
//! `0xb1`. One attach may carry one unsettled map8 `0xc1` after four nulls.
//! Declare `0x31` and discharge `0x32` each carry one transaction name. The
//! SASL header uses protocol id 3. Mechanisms `0x40`, init `0x41`, challenge
//! `0x42`, response `0x43`, and outcome `0x44` use frame type `0x01`. The
//! WebSocket
//! variants carry one `WSU2`
//! frame in the broker body. `coap` is ordered UDP: a stream keeps one token,
//! and later frames are confirmable. `ws-coap` is one WebSocket binary frame
//! per CoAP message. `coap+tcp` and `coaps+tcp` exchange CSM `00 e1`, then one
//! length-prefixed message. `coaps+ws` is that WebSocket on TLS. `WSU2` is
//! private to this crate.
//!
//! [`CoapDtlsSession`] stays off `serve_coap` and `serve_ws_coap`. It runs
//! the `dtls` crate over UDP. The bytes after the handshake are a datagram
//! from the existing CoAP header encoder.

mod broker_server;
mod coap;
mod coap_dtls;
mod coap_tcp;
mod coap_udp;
mod coap_ws;
mod oscore;
mod id;
mod limit;
mod route;
mod wire;
mod wsu2;

#[cfg(any(feature = "mqtt", feature = "amqp"))]
mod tls;

mod amqp;
#[cfg(feature = "amqp1")]
mod amqp1;
mod mqtt;

pub use amqp::{AmqpClientTransport, AmqpConfig, WebSocketAmqpClientTransport};
#[cfg(feature = "amqp1")]
pub use amqp1::{
    Amqp1Role, encode_amqp1_attach, encode_amqp1_attach_addresses, encode_amqp1_attach_unsettled,
    encode_amqp1_begin, encode_amqp1_close, encode_amqp1_declare, encode_amqp1_detach,
    encode_amqp1_discharge, encode_amqp1_disposition, encode_amqp1_end, encode_amqp1_flow,
    encode_amqp1_header,
    encode_amqp1_open, encode_amqp1_sasl_challenge, encode_amqp1_sasl_header,
    encode_amqp1_sasl_init, encode_amqp1_sasl_mechanisms, encode_amqp1_sasl_outcome,
    encode_amqp1_sasl_response, encode_amqp1_transfer, encode_amqp1_transfer_data,
};
pub use broker_server::{RunningBroker, serve_amqp, serve_mqtt};
pub use coap_dtls::CoapDtlsSession;
pub use coap_tcp::{serve_coap_tcp, serve_coaps_tcp};
pub use coap_udp::{
    CoapClientTransport, OscoreContext, RunningCoap, serve_coap, serve_coap_oscore,
    serve_ws_coap_udp,
};
pub use coap_ws::{WebSocketCoapClientTransport, serve_coaps_ws, serve_ws_coap};
pub use mqtt::{
    MqttClientTransport, MqttConfig, MqttConnectVersion, MqttSessionTable,
    WebSocketMqttClientTransport, decode_auth_frame, decode_connack_v5, decode_subscribe_frame,
    encode_auth_frame, encode_connect_frame, encode_publish_topic_alias, encode_subscribe_frame,
    spend_receive_quota,
};

/// `connect` text when this crate is built without feature `mqtt`.
pub const MQTT_NOT_LINKED: &str =
    "rumqttc is not linked; json-rpc-iot was built without feature mqtt";

/// `connect` text when this crate is built without feature `amqp`.
pub const AMQP_NOT_LINKED: &str =
    "lapin is not linked; json-rpc-iot was built without feature amqp";

/// `connect_v1` text when this crate is built without feature `amqp1`.
pub const AMQP1_NOT_LINKED: &str =
    "json-rpc-iot was built without feature amqp1";
