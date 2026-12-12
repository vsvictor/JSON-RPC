//! One listener on the existing [`json_rpc::listen`] plan.
//!
//! A blank broker string does not start a broker. The four sockets and each
//! extra are `127.0.0.1:0`. A blank SRT passphrase stays unset. This module
//! does not read an address or a passphrase from the environment.

use std::collections::BTreeMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::bind::BindingError;

/// Listeners started by one [`json_rpc::listen`] call, and the runtime they use.
#[derive(uniffi::Object)]
pub struct FfiListener {
    handle: Mutex<Option<json_rpc::ListenHandle>>,
    runtime: tokio::runtime::Runtime,
    tcp: String,
    udp: String,
    tls: String,
    quic: String,
    extras: BTreeMap<String, String>,
}

#[uniffi::export]
impl FfiListener {
    /// Bind TCP, UDP, TLS, and QUIC, then the named extras, then a broker only for a real URL.
    ///
    /// `None`, an empty string, and whitespace leave that broker and the SRT
    /// passphrase unset. A set URL keeps the other fields of
    /// [`json_rpc::MqttConfig::default`] or [`json_rpc::AmqpConfig::default`].
    /// Each extra name is trimmed. An empty or unknown name, a dedicated port
    /// (`tcp`, `udp`, `tls`, `quic`), or a broker name (`mqtt`, `amqp`,
    /// `ws-mqtt`, `ws-amqp`) fails before [`json_rpc::listen`].
    ///
    /// # Errors
    ///
    /// [`BindingError`] when a name is refused, the PEM is rejected, a socket
    /// does not bind, or the broker refuses the URL. The refusal text does not
    /// include the URL or the passphrase.
    #[uniffi::constructor]
    pub fn listen(
        cert_pem: String,
        key_pem: String,
        mqtt_url: Option<String>,
        amqp_url: Option<String>,
        extras: Vec<String>,
        srt_passphrase: Option<String>,
    ) -> Result<Arc<Self>, BindingError> {
        open(
            cert_pem,
            key_pem,
            mqtt_url,
            amqp_url,
            extras,
            srt_passphrase,
            None,
        )
    }

    /// [`Self::listen`] with an explicit client-root PEM for the QUIC listeners.
    ///
    /// An empty string keeps the former path. This does not read the environment
    /// and does not use `JSON_RPC_CA`. The PEM bytes are not copied into the error.
    ///
    /// # Errors
    ///
    /// The same refusals as [`Self::listen`]. A non-empty PEM that does not parse
    /// is `empty PEM` and leaves no listener.
    #[uniffi::constructor]
    pub fn listen_with_client_roots(
        cert_pem: String,
        key_pem: String,
        mqtt_url: Option<String>,
        amqp_url: Option<String>,
        extras: Vec<String>,
        srt_passphrase: Option<String>,
        client_roots_pem: String,
    ) -> Result<Arc<Self>, BindingError> {
        open(
            cert_pem,
            key_pem,
            mqtt_url,
            amqp_url,
            extras,
            srt_passphrase,
            Some(client_roots_pem),
        )
    }

    /// Local TCP address. The plan port was 0, so this port is the one the OS chose.
    pub fn tcp_addr(&self) -> String {
        self.tcp.clone()
    }

    /// Local UDP address. The plan port was 0, so this port is the one the OS chose.
    pub fn udp_addr(&self) -> String {
        self.udp.clone()
    }

    /// Local TLS address. The plan port was 0, so this port is the one the OS chose.
    pub fn tls_addr(&self) -> String {
        self.tls.clone()
    }

    /// Local QUIC address. The plan port was 0, so this port is the one the OS chose.
    pub fn quic_addr(&self) -> String {
        self.quic.clone()
    }

    /// Address [`json_rpc::ListenHandle::listener_addr`] reported for `name`.
    ///
    /// A name this call skipped and a name that was not requested are `None`.
    /// The string stays after [`Self::close`].
    pub fn extra_addr(&self, name: String) -> Option<String> {
        self.extras.get(name.trim()).cloned()
    }

    /// Stop the listeners on the runtime that started them.
    ///
    /// The first call is [`json_rpc::ListenHandle::close`]. A later call finds
    /// the handle already taken.
    pub fn close(&self) {
        self.shutdown();
    }
}

impl FfiListener {
    fn shutdown(&self) {
        let handle = match self.handle.lock() {
            Ok(mut slot) => slot.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        if let Some(handle) = handle {
            self.runtime.block_on(handle.close());
        }
    }
}

impl Drop for FfiListener {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn open(
    cert_pem: String,
    key_pem: String,
    mqtt_url: Option<String>,
    amqp_url: Option<String>,
    extras: Vec<String>,
    srt_passphrase: Option<String>,
    client_roots_pem: Option<String>,
) -> Result<Arc<FfiListener>, crate::bind::BindingError> {
    let named = match named_extras(&extras) {
        Ok(named) => named,
        Err(message) => return Err(crate::bind::BindingError::FfiError(message)),
    };
    let mqtt = present_url(mqtt_url);
    let amqp = present_url(amqp_url);
    let passphrase = present_url(srt_passphrase);
    let hidden = [mqtt.clone(), amqp.clone()];
    let hidden_passphrase = passphrase.clone();
    let plan_extras = named.iter().map(|(_, kind)| (*kind, loopback())).collect();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_io()
        .enable_time()
        .build()
        .map_err(|error| crate::bind::BindingError::FfiError(error.to_string()))?;
    let started = runtime.block_on(async move {
        let mut crypto = json_rpc::prepare_pem(cert_pem.as_bytes(), key_pem.as_bytes())
            .map_err(|error| error.to_string())?;
        if let Some(roots) = client_roots_pem {
            crypto = crypto.with_client_roots(roots.as_bytes());
        }
        let server = Arc::new(json_rpc::RpcServer::new());
        json_rpc::listen(
            server,
            listen_plan(mqtt, amqp, plan_extras, passphrase),
            crypto,
        )
        .await
        .map_err(|error| error.to_string())
    });
    let handle = match started {
        Ok(handle) => handle,
        Err(message) => {
            return Err(crate::bind::BindingError::FfiError(hide_urls(
                message,
                &hidden,
                hidden_passphrase.as_deref(),
            )));
        }
    };
    let mut extra_addrs = BTreeMap::new();
    for (name, kind) in named {
        if let Some(addr) = handle.listener_addr(kind) {
            extra_addrs.insert(name, addr.to_string());
        }
    }
    Ok(Arc::new(FfiListener {
        tcp: handle.tcp_addr().to_string(),
        udp: handle.udp_addr().to_string(),
        tls: handle.tls_addr().to_string(),
        quic: handle.quic_addr().to_string(),
        extras: extra_addrs,
        handle: Mutex::new(Some(handle)),
        runtime,
    }))
}

fn present_url(value: Option<String>) -> Option<String> {
    let value = value?;
    let trimmed = value.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_owned())
    }
}

fn loopback() -> SocketAddr {
    SocketAddr::from((Ipv4Addr::new(127, 0, 0, 1), 0))
}

fn listen_plan(
    mqtt: Option<String>,
    amqp: Option<String>,
    extras: Vec<(json_rpc::TransportKind, SocketAddr)>,
    srt_passphrase: Option<String>,
) -> json_rpc::ListenPlan {
    let socket = loopback();
    json_rpc::ListenPlan {
        tcp: socket,
        udp: socket,
        tls: socket,
        quic: socket,
        extras,
        srt_passphrase,
        shutdown_deadline: Duration::from_secs(5),
        mqtt: mqtt.map(mqtt_config),
        amqp: amqp.map(amqp_config),
    }
}

fn mqtt_config(broker_url: String) -> json_rpc::MqttConfig {
    json_rpc::MqttConfig {
        broker_url,
        ..json_rpc::MqttConfig::default()
    }
}

fn amqp_config(broker_url: String) -> json_rpc::AmqpConfig {
    json_rpc::AmqpConfig {
        broker_url,
        ..json_rpc::AmqpConfig::default()
    }
}

fn hide_urls(message: String, urls: &[Option<String>], passphrase: Option<&str>) -> String {
    let mut message = message;
    for url in urls.iter().flatten() {
        if !url.is_empty() {
            message = message.replace(url, "<redacted>");
        }
    }
    if let Some(passphrase) = passphrase.filter(|value| !value.is_empty()) {
        message = message.replace(passphrase, "<redacted>");
    }
    message
}

/// The thirty CLI names, in the same order as `ProcessConfig::transport_by_name`.
fn kind_by_name(name: &str) -> Option<json_rpc::TransportKind> {
    use json_rpc::TransportKind;
    Some(match name {
        "http1" => TransportKind::Http1,
        "quic" => TransportKind::Quic,
        "tcp" => TransportKind::Tcp,
        "tls" => TransportKind::Tls,
        "ws-tcp" => TransportKind::WebSocketTcp,
        "ws-http1" => TransportKind::WebSocketHttp1,
        "ws-tls" => TransportKind::WebSocketTls,
        "ws-quic" => TransportKind::WebSocketQuic,
        "ws-http3" => TransportKind::WebSocketHttp3,
        "srt" => TransportKind::Srt,
        "ws-srt" => TransportKind::WebSocketSrt,
        "sctp" => TransportKind::Sctp,
        "ws-sctp" => TransportKind::WebSocketSctp,
        "mqtt" => TransportKind::Mqtt,
        "amqp" => TransportKind::Amqp,
        "ws-mqtt" => TransportKind::WebSocketMqtt,
        "ws-amqp" => TransportKind::WebSocketAmqp,
        "udp" => TransportKind::Udp,
        "rtp" => TransportKind::Rtp,
        "rudp" => TransportKind::Rudp,
        "udplite" => TransportKind::UdpLite,
        "dccp" => TransportKind::Dccp,
        "ws-udp" => TransportKind::WebSocketUdp,
        "ws-rtp" => TransportKind::WebSocketRtp,
        "ws-rudp" => TransportKind::WebSocketRudp,
        "ws-udplite" => TransportKind::WebSocketUdpLite,
        "ws-dccp" => TransportKind::WebSocketDccp,
        "http3" => TransportKind::Http3,
        "coap" => TransportKind::Coap,
        "ws-coap" => TransportKind::WebSocketCoap,
        _ => return None,
    })
}

fn refuse_before_socket(kind: json_rpc::TransportKind) -> Option<String> {
    match kind {
        json_rpc::TransportKind::Tcp
        | json_rpc::TransportKind::Udp
        | json_rpc::TransportKind::Tls
        | json_rpc::TransportKind::Quic => Some(format!("{kind:?} uses a dedicated port")),
        json_rpc::TransportKind::Mqtt
        | json_rpc::TransportKind::Amqp
        | json_rpc::TransportKind::WebSocketMqtt
        | json_rpc::TransportKind::WebSocketAmqp => Some(format!(
            "{kind:?} is a broker URL on ListenPlan, not a bind address"
        )),
        _ => None,
    }
}

fn named_extras(names: &[String]) -> Result<Vec<(String, json_rpc::TransportKind)>, String> {
    let mut named = Vec::with_capacity(names.len());
    for name in names {
        let trimmed = name.trim();
        if trimmed.is_empty() {
            return Err("unknown transport".to_owned());
        }
        let kind = kind_by_name(trimmed).ok_or_else(|| "unknown transport".to_owned())?;
        if let Some(message) = refuse_before_socket(kind) {
            return Err(message);
        }
        named.push((trimmed.to_owned(), kind));
    }
    Ok(named)
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, SocketAddr};

    use super::*;

    fn pem() -> (String, String) {
        let identity =
            rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).expect("pem");
        (identity.cert.pem(), identity.key_pair.serialize_pem())
    }

    fn opened(text: &str) -> SocketAddr {
        let address: SocketAddr = text.parse().expect("local address");
        assert_eq!(address.ip(), Ipv4Addr::new(127, 0, 0, 1));
        assert_ne!(address.port(), 0);
        address
    }

    fn refused(
        mqtt_url: Option<String>,
        extras: Vec<String>,
        passphrase: Option<String>,
    ) -> String {
        let (cert, key) = pem();
        match FfiListener::listen(cert, key, mqtt_url, None, extras, passphrase) {
            Ok(listener) => {
                listener.close();
                panic!("refused name returned listeners");
            }
            Err(error) => error.to_string(),
        }
    }

    #[test]
    fn blank_urls_stay_unset_and_the_plan_ports_are_zero() {
        assert!(present_url(None).is_none());
        assert!(present_url(Some(String::new())).is_none());
        assert!(present_url(Some(" \n\t".to_owned())).is_none());
        let plan = listen_plan(None, None, Vec::new(), None);
        assert_eq!(plan.tcp.port(), 0);
        assert_eq!(plan.udp.port(), 0);
        assert_eq!(plan.tls.port(), 0);
        assert_eq!(plan.quic.port(), 0);
        assert!(plan.extras.is_empty());
        assert!(plan.srt_passphrase.is_none());
        assert_eq!(plan.shutdown_deadline, Duration::from_secs(5));
        assert!(plan.mqtt.is_none());
        assert!(plan.amqp.is_none());
        let mqtt = mqtt_config("mqtt://broker.example:1883".to_owned());
        assert_eq!(mqtt.broker_url, "mqtt://broker.example:1883");
        assert_eq!(mqtt.request_topic, "json-rpc/requests");
        assert_ne!(mqtt.broker_url, json_rpc::MqttConfig::default().broker_url);
        let amqp = amqp_config("amqp://caller:secret@broker.example:5672/%2f".to_owned());
        assert_eq!(
            amqp.broker_url,
            "amqp://caller:secret@broker.example:5672/%2f"
        );
        assert_eq!(amqp.request_queue, "json-rpc.requests");
        assert_ne!(amqp.broker_url, json_rpc::AmqpConfig::default().broker_url);
        let phrase = listen_plan(
            None,
            None,
            Vec::new(),
            present_url(Some("  phrase  ".to_owned())),
        );
        assert_eq!(phrase.srt_passphrase.as_deref(), Some("phrase"));
        assert!(
            listen_plan(None, None, Vec::new(), present_url(Some(" \t".to_owned())),)
                .srt_passphrase
                .is_none()
        );
    }

    #[test]
    fn names_are_trimmed_and_dedicated_or_broker_kinds_stay_out_of_extras() {
        assert_eq!(
            named_extras(&[String::new()]).unwrap_err(),
            "unknown transport"
        );
        assert_eq!(
            named_extras(&["  ".to_owned()]).unwrap_err(),
            "unknown transport"
        );
        assert_eq!(
            named_extras(&["nope".to_owned()]).unwrap_err(),
            "unknown transport"
        );
        for (name, text) in [
            ("tcp", "Tcp uses a dedicated port"),
            ("udp", "Udp uses a dedicated port"),
            ("tls", "Tls uses a dedicated port"),
            ("quic", "Quic uses a dedicated port"),
            (
                " mqtt ",
                "Mqtt is a broker URL on ListenPlan, not a bind address",
            ),
            (
                "amqp",
                "Amqp is a broker URL on ListenPlan, not a bind address",
            ),
            (
                "ws-mqtt",
                "WebSocketMqtt is a broker URL on ListenPlan, not a bind address",
            ),
            (
                "ws-amqp",
                "WebSocketAmqp is a broker URL on ListenPlan, not a bind address",
            ),
        ] {
            let error = named_extras(&[name.to_owned()]).unwrap_err();
            assert_eq!(error, text);
            assert!(!error.contains("gateway"));
        }
        let named = named_extras(&[" http1 ".to_owned(), "rtp".to_owned(), "ws-srt".to_owned()])
            .expect("extras");
        assert_eq!(
            named,
            vec![
                ("http1".to_owned(), json_rpc::TransportKind::Http1),
                ("rtp".to_owned(), json_rpc::TransportKind::Rtp),
                ("ws-srt".to_owned(), json_rpc::TransportKind::WebSocketSrt),
            ]
        );
        let plan = listen_plan(
            None,
            None,
            named.iter().map(|(_, kind)| (*kind, loopback())).collect(),
            None,
        );
        assert!(
            plan.extras
                .iter()
                .all(|(_, addr)| { addr.port() == 0 && addr.ip() == Ipv4Addr::new(127, 0, 0, 1) })
        );
    }

    #[test]
    fn error_text_hides_the_url_and_the_passphrase() {
        let url = "mqtt://127.0.0.1:9";
        let passphrase = "phase-m-srt-secret";
        let hidden = hide_urls(
            format!("down {url} {passphrase}"),
            &[Some(url.to_owned()), None],
            Some(passphrase),
        );
        assert_eq!(hidden, "down <redacted> <redacted>");
        assert!(!hidden.contains(url));
        assert!(!hidden.contains(passphrase));
    }

    #[test]
    fn absent_broker_url_binds_four_sockets_and_closes() {
        for (urls, passphrase) in [
            ((None, None), None),
            (
                (Some(String::new()), Some(String::new())),
                Some(String::new()),
            ),
            (
                (Some("  ".to_owned()), Some(" \t".to_owned())),
                Some(" \t".to_owned()),
            ),
        ] {
            let (cert, key) = pem();
            let listener = FfiListener::listen(cert, key, urls.0, urls.1, Vec::new(), passphrase)
                .expect("listen");
            let tcp = opened(&listener.tcp_addr());
            opened(&listener.udp_addr());
            opened(&listener.tls_addr());
            opened(&listener.quic_addr());
            assert!(listener.extra_addr("http1".to_owned()).is_none());
            listener.close();
            std::net::TcpListener::bind(tcp).expect("tcp port stayed open");
        }
    }

    #[cfg(not(feature = "mqtt"))]
    #[test]
    fn mqtt_url_without_the_feature_is_the_unlinked_text() {
        let (cert, key) = pem();
        let url = "mqtt://127.0.0.1:9".to_owned();
        let error = match FfiListener::listen(cert, key, Some(url.clone()), None, Vec::new(), None)
        {
            Ok(listener) => {
                listener.close();
                panic!("mqtt feature off still returned listeners");
            }
            Err(error) => error.to_string(),
        };
        assert_eq!(error, json_rpc::MQTT_NOT_LINKED);
        assert!(!error.contains("gateway"));
        assert!(!error.contains(&url));
    }

    #[cfg(not(feature = "amqp"))]
    #[test]
    fn amqp_url_without_the_feature_is_the_unlinked_text() {
        let (cert, key) = pem();
        let url = "amqp://127.0.0.1:9".to_owned();
        let error = match FfiListener::listen(cert, key, None, Some(url.clone()), Vec::new(), None)
        {
            Ok(listener) => {
                listener.close();
                panic!("amqp feature off still returned listeners");
            }
            Err(error) => error.to_string(),
        };
        assert_eq!(error, json_rpc::AMQP_NOT_LINKED);
        assert!(!error.contains("gateway"));
        assert!(!error.contains(&url));
    }

    #[test]
    fn http1_extra_binds_beside_the_four_sockets() {
        let (cert, key) = pem();
        let listener = FfiListener::listen(cert, key, None, None, vec!["http1".to_owned()], None)
            .expect("listen");
        let tcp = listener.tcp_addr();
        opened(&tcp);
        opened(&listener.udp_addr());
        opened(&listener.tls_addr());
        opened(&listener.quic_addr());
        let extra = listener.extra_addr("http1".to_owned()).expect("http1");
        opened(&extra);
        assert!(listener.extra_addr("absent".to_owned()).is_none());
        listener.close();
        assert_eq!(listener.tcp_addr(), tcp);
        assert_eq!(
            listener.extra_addr("http1".to_owned()).as_deref(),
            Some(extra.as_str())
        );
    }

    #[test]
    fn mqtt_name_is_refused_before_listen_even_when_the_url_is_set() {
        let url = "mqtt://127.0.0.1:9".to_owned();
        let error = refused(Some(url.clone()), vec!["mqtt".to_owned()], None);
        assert_eq!(
            error,
            "Mqtt is a broker URL on ListenPlan, not a bind address"
        );
        assert!(!error.contains("gateway"));
        assert!(!error.contains(&url));
    }

    #[test]
    fn tcp_name_uses_a_dedicated_port() {
        let error = refused(None, vec!["tcp".to_owned()], None);
        assert_eq!(error, "Tcp uses a dedicated port");
        assert!(!error.contains("gateway"));
    }

    #[test]
    fn bad_client_roots_are_empty_pem_and_leave_no_listener() {
        let (cert, key) = pem();
        let error = match FfiListener::listen_with_client_roots(
            cert,
            key,
            None,
            None,
            Vec::new(),
            None,
            "not-a-certificate SECRET-ROOTS".to_owned(),
        ) {
            Ok(listener) => {
                listener.close();
                panic!("bad PEM kept the listeners");
            }
            Err(error) => error.to_string(),
        };
        assert_eq!(error, "empty PEM");
        assert!(!error.contains("SECRET-ROOTS"));
        assert!(!error.contains("JSON_RPC_CA"));
    }

    #[test]
    fn unknown_name_fails_before_listen() {
        let error = refused(None, vec!["not-a-transport".to_owned()], None);
        assert_eq!(error, "unknown transport");
        assert!(!error.contains("gateway"));
    }

    /// DCCP success on this host is a skip, not a Linux listener.
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    #[test]
    fn dccp_skip_keeps_the_four_sockets_and_has_no_address() {
        let (cert, key) = pem();
        let listener = FfiListener::listen(cert, key, None, None, vec!["dccp".to_owned()], None)
            .expect("dccp is skipped on this host");
        opened(&listener.tcp_addr());
        opened(&listener.udp_addr());
        opened(&listener.tls_addr());
        opened(&listener.quic_addr());
        assert!(listener.extra_addr("dccp".to_owned()).is_none());
        listener.close();
    }

    /// UDP-Lite is not the DCCP skip. Its refusal still fails the call.
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    #[test]
    fn udplite_refusal_fails_the_call() {
        let error = refused(None, vec!["udplite".to_owned()], None);
        assert_eq!(error, json_rpc::UDP_LITE_UNAVAILABLE);
        assert!(!error.contains("gateway"));
    }

    #[cfg(not(feature = "srt"))]
    #[test]
    fn srt_without_the_feature_is_the_unlinked_text() {
        let passphrase = "phase-m-srt-secret";
        let error = refused(None, vec!["srt".to_owned()], Some(passphrase.to_owned()));
        assert_eq!(
            error,
            "libsrt is not linked; json-rpc-datagram was built without feature srt"
        );
        assert!(!error.contains(passphrase));
        assert!(!error.contains("gateway"));
    }

    /// Name cells of `docs/TRANSPORTS.md`, in file order. The flow cell is not read.
    fn catalog_names() -> Vec<&'static str> {
        let text = include_str!("../../docs/TRANSPORTS.md");
        let mut lines = text.lines().peekable();
        while let Some(line) = lines.next() {
            if line.starts_with('|') && lines.peek().is_some_and(|next| next.contains("---")) {
                lines.next();
                break;
            }
        }
        let mut names = Vec::new();
        for line in lines {
            if !line.starts_with('|') {
                break;
            }
            let name = line
                .split('|')
                .map(str::trim)
                .find(|cell| !cell.is_empty())
                .expect("name")
                .trim_matches('`');
            names.push(name);
        }
        names
    }

    fn catalog_kinds() -> [json_rpc::TransportKind; 30] {
        use json_rpc::TransportKind;
        [
            TransportKind::Quic,
            TransportKind::Tcp,
            TransportKind::Tls,
            TransportKind::WebSocketTcp,
            TransportKind::WebSocketHttp1,
            TransportKind::WebSocketTls,
            TransportKind::WebSocketQuic,
            TransportKind::WebSocketHttp3,
            TransportKind::Srt,
            TransportKind::WebSocketSrt,
            TransportKind::Sctp,
            TransportKind::WebSocketSctp,
            TransportKind::Mqtt,
            TransportKind::Amqp,
            TransportKind::WebSocketMqtt,
            TransportKind::WebSocketAmqp,
            TransportKind::Http1,
            TransportKind::Http3,
            TransportKind::Coap,
            TransportKind::WebSocketCoap,
            TransportKind::Udp,
            TransportKind::Rtp,
            TransportKind::Rudp,
            TransportKind::UdpLite,
            TransportKind::Dccp,
            TransportKind::WebSocketUdp,
            TransportKind::WebSocketRtp,
            TransportKind::WebSocketRudp,
            TransportKind::WebSocketUdpLite,
            TransportKind::WebSocketDccp,
        ]
    }

    #[test]
    fn kind_by_name_follows_the_catalog_once() {
        let names = catalog_names();
        let kinds = catalog_kinds();
        assert_eq!(names.len(), kinds.len());
        let mut seen = Vec::new();
        for (name, kind) in names.iter().zip(kinds) {
            let parsed = kind_by_name(name).unwrap_or_else(|| panic!("missing {name}"));
            // The pair is the variant, so two names with one flow still fail when swapped.
            assert_eq!(parsed, kind, "{name}");
            assert!(!seen.contains(&kind), "duplicate {name}");
            seen.push(kind);
        }
        assert_eq!(seen.len(), kinds.len());
        assert!(kind_by_name("").is_none());
        assert!(kind_by_name("not-a-transport").is_none());
    }
}
