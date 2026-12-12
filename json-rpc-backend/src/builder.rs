//! Address plan, plugins, and the listeners.

use std::{
    collections::HashMap,
    ffi::{OsStr, OsString},
    future::Future,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    time::Duration,
};

use json_rpc_runtime::{AmqpConfig, ListenHandle, ListenPlan, MqttConfig, TransportKind};
use json_rpc_server::{BoxedPlugin, FromSettings, Maintenance, RpcServer, ServerPlugin};

const DEFAULT_INSTANCE_ID: &str = "json-rpc-backend";
const DEFAULT_TCP_PORT: u16 = 8081;
const DEFAULT_UDP_PORT: u16 = 8081;
const DEFAULT_TLS_PORT: u16 = 8443;
const DEFAULT_QUIC_PORT: u16 = 8443;

const READ_KEYS: &[&str] = &[
    "BACKEND_BIND",
    "BACKEND_PORT",
    "BACKEND_TCP_PORT",
    "BACKEND_UDP_PORT",
    "BACKEND_TLS_PORT",
    "BACKEND_QUIC_PORT",
    "BACKEND_TLS_CERT_FILE",
    "BACKEND_TLS_KEY_FILE",
    "BACKEND_ID",
];

const BROKER_PORT_KEYS: &[&str] = &[
    "BACKEND_MQTT_PORT",
    "BACKEND_AMQP_PORT",
    "BACKEND_WS_MQTT_PORT",
    "BACKEND_WS_AMQP_PORT",
];

const BROKER_URL_KEYS: &[&str] = &["BACKEND_MQTT_URL", "BACKEND_AMQP_URL"];

const SRT_PASSPHRASE_LEN: &str = "SRT passphrase must be 10 to 79 bytes and contain no NUL";
const SRT_PASSPHRASE_REQUIRES: &str = "SRT passphrase requires an srt or ws-srt listener";
const SRT_PASSPHRASE_REQUIRED: &str = "SRT passphrase is required";

type Configure = Box<dyn FnOnce(&RpcServer) + Send>;

/// Failure while reading the plan or starting the listeners.
#[derive(Debug)]
pub struct BackendError {
    message: String,
}

impl BackendError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl std::fmt::Display for BackendError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for BackendError {}

/// Plan for [`Backend`].
///
/// The builder stores plugins and calls them from [`Self::build`]. It does not
/// register `health`, `echo`, or `identify`. [`Self::from_dotenv`] stores the
/// merged environment for [`Self::plugin_from_env`] and does not register a
/// method either.
pub struct BackendBuilder {
    bind: IpAddr,
    tcp_port: u16,
    udp_port: u16,
    tls_port: u16,
    quic_port: u16,
    cert_file: Option<PathBuf>,
    key_file: Option<PathBuf>,
    instance_id: String,
    allow_ephemeral: bool,
    configure: Option<Configure>,
    plugins: Vec<BoxedPlugin>,
    extras: Vec<(TransportKind, u16)>,
    srt_passphrase: Option<String>,
    mqtt_url: Option<String>,
    amqp_url: Option<String>,
    loaded: Option<HashMap<String, String>>,
}

impl Default for BackendBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl BackendBuilder {
    /// Defaults: `127.0.0.1`, TCP `8081`, UDP `8081`, TLS `8443`, QUIC `8443`.
    ///
    /// The instance id is `json-rpc-backend`. TLS and QUIC stay in the plan.
    pub fn new() -> Self {
        Self {
            bind: IpAddr::V4(Ipv4Addr::LOCALHOST),
            tcp_port: DEFAULT_TCP_PORT,
            udp_port: DEFAULT_UDP_PORT,
            tls_port: DEFAULT_TLS_PORT,
            quic_port: DEFAULT_QUIC_PORT,
            cert_file: None,
            key_file: None,
            instance_id: DEFAULT_INSTANCE_ID.to_owned(),
            allow_ephemeral: false,
            configure: None,
            plugins: Vec::new(),
            extras: Vec::new(),
            srt_passphrase: None,
            mqtt_url: None,
            amqp_url: None,
            loaded: None,
        }
    }

    /// Read the process environment with [`Self::from_env_pairs`].
    ///
    /// # Errors
    ///
    /// The same errors as [`Self::from_env_pairs`].
    pub fn from_env() -> Result<Self, BackendError> {
        Self::from_env_pairs(std::env::vars_os())
    }

    /// Apply `pairs` on top of [`Self::new`].
    ///
    /// A missing key keeps the default. `BACKEND_PORT` fills TCP and UDP, then
    /// `BACKEND_TCP_PORT` and `BACKEND_UDP_PORT` replace those two. TLS stays
    /// `8443` until `BACKEND_TLS_PORT`. QUIC stays `8443` until `BACKEND_QUIC_PORT`.
    /// A listener key stores that kind and port. `BACKEND_SRT_PASSPHRASE` stores
    /// the passphrase. `BACKEND_MQTT_PORT`, `BACKEND_AMQP_PORT`,
    /// `BACKEND_WS_MQTT_PORT`, and `BACKEND_WS_AMQP_PORT` are a port, not a
    /// broker URL. `BACKEND_MQTT_URL` and `BACKEND_AMQP_URL` fill the listen
    /// plan. A missing URL leaves that server off. An unknown key, including
    /// `BACKEND_NOT_A_LISTENER`, is ignored.
    ///
    /// # Errors
    ///
    /// A read key, a listener key, the SRT passphrase, a broker port, or a
    /// broker URL has an empty value, a value of only spaces, or a non-Unicode
    /// value. `BACKEND_BIND` is not an IP address. A port is not a whole `u16`.
    /// A set broker port is not a broker URL.
    pub fn from_env_pairs<I, K, V>(pairs: I) -> Result<Self, BackendError>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<OsStr>,
        V: AsRef<OsStr>,
    {
        let mut builder = Self::new();
        let mut values = HashMap::<String, String>::new();
        for (key, value) in pairs {
            let Some(key) = key.as_ref().to_str() else {
                continue;
            };
            let read = READ_KEYS.contains(&key);
            let broker_port = BROKER_PORT_KEYS.contains(&key);
            let broker_url = BROKER_URL_KEYS.contains(&key);
            let listener = extra_kind(key);
            let passphrase = key == "BACKEND_SRT_PASSPHRASE";
            if !read && !broker_port && !broker_url && listener.is_none() && !passphrase {
                continue;
            }
            let Some(text) = value.as_ref().to_str() else {
                return Err(BackendError::new(format!("{key} is not Unicode")));
            };
            let text = text.trim();
            if text.is_empty() {
                return Err(BackendError::new(format!("{key} is empty")));
            }
            if broker_port {
                return Err(BackendError::new(format!(
                    "{key} is a port, not a broker URL"
                )));
            }
            if broker_url {
                match key {
                    "BACKEND_MQTT_URL" => builder.mqtt_url = Some(text.to_owned()),
                    "BACKEND_AMQP_URL" => builder.amqp_url = Some(text.to_owned()),
                    _ => {}
                }
                continue;
            }
            if let Some(kind) = listener {
                builder.extras.push((kind, parse_port(key, text)?));
                continue;
            }
            if passphrase {
                builder.srt_passphrase = Some(text.to_owned());
                continue;
            }
            values.insert(key.to_owned(), text.to_owned());
        }
        if let Some(bind) = values.get("BACKEND_BIND") {
            builder.bind = bind
                .parse::<IpAddr>()
                .map_err(|_| BackendError::new("BACKEND_BIND is not an IP address"))?;
        }
        if let Some(port) = values.get("BACKEND_PORT") {
            let port = parse_port("BACKEND_PORT", port)?;
            builder.tcp_port = port;
            builder.udp_port = port;
        }
        if let Some(port) = values.get("BACKEND_TCP_PORT") {
            builder.tcp_port = parse_port("BACKEND_TCP_PORT", port)?;
        }
        if let Some(port) = values.get("BACKEND_UDP_PORT") {
            builder.udp_port = parse_port("BACKEND_UDP_PORT", port)?;
        }
        if let Some(port) = values.get("BACKEND_TLS_PORT") {
            builder.tls_port = parse_port("BACKEND_TLS_PORT", port)?;
        }
        if let Some(port) = values.get("BACKEND_QUIC_PORT") {
            builder.quic_port = parse_port("BACKEND_QUIC_PORT", port)?;
        }
        if let Some(path) = values.get("BACKEND_TLS_CERT_FILE") {
            builder.cert_file = Some(PathBuf::from(path));
        }
        if let Some(path) = values.get("BACKEND_TLS_KEY_FILE") {
            builder.key_file = Some(PathBuf::from(path));
        }
        if let Some(id) = values.get("BACKEND_ID") {
            builder.instance_id = id.clone();
        }
        Ok(builder)
    }

    /// Read the nearest `.env` and the process environment, then apply
    /// [`Self::from_env_pairs`].
    ///
    /// Search starts at the current directory and walks to parents. A missing
    /// file is not an error. A process variable wins over the file, including
    /// an empty string. The merged Unicode map is stored for
    /// [`Self::plugin_from_env`].
    ///
    /// # Errors
    ///
    /// The current directory could not be read, or [`Self::from_dotenv_at`] failed.
    pub fn from_dotenv() -> Result<Self, BackendError> {
        let start = std::env::current_dir()
            .map_err(|error| BackendError::new(format!("current directory: {error}")))?;
        Self::from_dotenv_at(start, std::env::vars_os())
    }

    /// Read the nearest `.env` from `start` and apply `pairs` over it.
    ///
    /// `pairs` are the process variables. Search starts at `start`. When
    /// `start/.env` is absent, the parent is next, until a file is found or the
    /// root is passed. Only the first file is used. A missing file is not an
    /// error. An empty line and a line whose first visible character is `#`
    /// are skipped. An `export` prefix and the spaces after it are removed.
    /// The first `=` splits the key and the value. The key is trimmed. A later
    /// line for the same key replaces the earlier one. The value is not
    /// trimmed. One surrounding pair of `"` or `'` is removed when the trimmed
    /// value is wrapped in that pair. Escapes such as `\n` stay as text. A
    /// process pair whose key and value are Unicode replaces the file value,
    /// including when the process value is empty. A pair that is not Unicode
    /// is passed to [`Self::from_env_pairs`] and is not stored for
    /// [`Self::plugin_from_env`]. Unknown keys stay ignored by
    /// [`Self::from_env_pairs`].
    ///
    /// # Errors
    ///
    /// `start` is not a directory. The file cannot be read or is not UTF-8.
    /// A line has no `=` or the key is empty. [`Self::from_env_pairs`] rejects
    /// a `BACKEND_*` value.
    pub fn from_dotenv_at<P, I, K, V>(start: P, pairs: I) -> Result<Self, BackendError>
    where
        P: AsRef<Path>,
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<OsStr>,
        V: AsRef<OsStr>,
    {
        let start = start.as_ref();
        if !start.is_dir() {
            return Err(BackendError::new(format!(
                "{} is not a directory",
                start.display()
            )));
        }
        let mut unicode = HashMap::<String, String>::new();
        if let Some(path) = nearest_dotenv(start) {
            let text = read_dotenv(&path)?;
            unicode = parse_dotenv(&path, &text)?;
        }
        let mut raw = Vec::new();
        for (key, value) in pairs {
            let key = key.as_ref();
            let value = value.as_ref();
            match (key.to_str(), value.to_str()) {
                (Some(key), Some(value)) => {
                    unicode.insert(key.to_owned(), value.to_owned());
                }
                _ => raw.push((key.to_os_string(), value.to_os_string())),
            }
        }
        let env_pairs: Vec<(OsString, OsString)> = unicode
            .iter()
            .map(|(key, value)| (OsString::from(key.clone()), OsString::from(value.clone())))
            .chain(raw)
            .collect();
        let mut builder = Self::from_env_pairs(env_pairs)?;
        builder.loaded = Some(unicode);
        Ok(builder)
    }

    /// Store the bind address. This does not open a socket.
    pub fn bind(mut self, address: IpAddr) -> Self {
        self.bind = address;
        self
    }

    /// Store the TCP port. This does not open a socket.
    pub fn tcp(mut self, port: u16) -> Self {
        self.tcp_port = port;
        self
    }

    /// Store the UDP port. This does not open a socket.
    pub fn udp(mut self, port: u16) -> Self {
        self.udp_port = port;
        self
    }

    /// Store the TLS port. This does not open a socket.
    pub fn tls(mut self, port: u16) -> Self {
        self.tls_port = port;
        self
    }

    /// Store the QUIC port. This does not open a socket.
    pub fn quic(mut self, port: u16) -> Self {
        self.quic_port = port;
        self
    }

    /// Store one extra listener. This does not open a socket.
    ///
    /// TCP, UDP, TLS, and QUIC stay on [`Self::tcp`], [`Self::udp`], [`Self::tls`],
    /// and [`Self::quic`].
    pub fn transport(mut self, kind: TransportKind, port: u16) -> Self {
        self.extras.push((kind, port));
        self
    }

    /// Store the SRT passphrase. This does not open a socket.
    pub fn srt_passphrase(mut self, passphrase: impl Into<String>) -> Self {
        self.srt_passphrase = Some(passphrase.into());
        self
    }

    /// Store the two PEM paths. The files are read in [`Self::build`].
    pub fn tls_files(mut self, cert: impl Into<PathBuf>, key: impl Into<PathBuf>) -> Self {
        self.cert_file = Some(cert.into());
        self.key_file = Some(key.into());
        self
    }

    /// Allow port `0`. Equal non-zero TCP/TLS or UDP/QUIC ports stay refused.
    pub fn allow_ephemeral_ports(mut self) -> Self {
        self.allow_ephemeral = true;
        self
    }

    /// Store the instance id returned by [`Backend::instance_id`].
    ///
    /// The string is not registered as a JSON-RPC method.
    pub fn instance_id(mut self, instance_id: impl Into<String>) -> Self {
        self.instance_id = instance_id.into();
        self
    }

    /// Run `configure` after [`RpcServer::new`] and before plugins.
    ///
    /// The closure may call `register`. This builder does not.
    pub fn configure<F>(mut self, configure: F) -> Self
    where
        F: FnOnce(&RpcServer) + Send + 'static,
    {
        self.configure = Some(Box::new(configure));
        self
    }

    /// Append `plugin`. [`Self::build`] installs plugins in this order.
    pub fn plugin(mut self, plugin: BoxedPlugin) -> Self {
        self.plugins.push(plugin);
        self
    }

    /// Append a plugin built from settings.
    ///
    /// `P` is built with [`FromSettings::from_values`]. A map stored by
    /// [`Self::from_dotenv`] or [`Self::from_dotenv_at`] is the source.
    /// Without that map, the process environment is read and `.env` is not
    /// searched. A non-Unicode process pair is skipped. This does not call
    /// `install`.
    ///
    /// # Errors
    ///
    /// A settings error is `configuring {name} plugin: {error}`. The text names
    /// the plugin and the key and does not contain the value.
    pub fn plugin_from_env<P>(self) -> Result<Self, BackendError>
    where
        P: ServerPlugin + FromSettings,
    {
        let values = match &self.loaded {
            Some(loaded) => loaded.clone(),
            None => process_unicode(),
        };
        let plugin = P::from_values(&values).map_err(|error| {
            BackendError::new(format!("configuring {} plugin: {error}", P::NAME))
        })?;
        Ok(self.plugin(BoxedPlugin::new(plugin)))
    }

    /// Validate the plan, read both PEM files, install plugins, and listen.
    ///
    /// Kind, port, and SRT passphrase checks run before the files are read.
    /// PEM parsing runs before `configure` and before `install`. A plugin error
    /// returns before listen. A kernel refusal happens in `listen`, after install,
    /// and shuts down listeners that already started.
    ///
    /// # Errors
    ///
    /// A repeated extra kind, a dedicated kind passed to [`Self::transport`], or
    /// an MQTT or AMQP kind. Port `0` without [`Self::allow_ephemeral_ports`].
    /// The same non-zero port inside one collision group. Split SRT ports, or
    /// an SRT passphrase the listener cannot use. A missing PEM path or file.
    /// A PEM document the TLS stack refuses. A plugin install error.
    /// A listener that could not bind, including one the kernel does not offer.
    pub async fn build(self) -> Result<Backend, BackendError> {
        self.validate_plan()?;
        let cert_pem = read_pem("BACKEND_TLS_CERT_FILE", self.cert_file.as_deref())?;
        let key_pem = read_pem("BACKEND_TLS_KEY_FILE", self.key_file.as_deref())?;
        let crypto = json_rpc_runtime::prepare_pem(&cert_pem, &key_pem)
            .map_err(|error| BackendError::new(error.to_string()))?;

        let server = RpcServer::new();
        if let Some(configure) = self.configure {
            configure(&server);
        }
        let mut maintenance = Vec::new();
        for plugin in self.plugins {
            let handle = plugin
                .install(&server)
                .await
                .map_err(|error| BackendError::new(error.to_string()))?;
            if let Some(job) = handle.into_maintenance() {
                maintenance.push(job);
            }
        }

        let plan = ListenPlan {
            tcp: SocketAddr::new(self.bind, self.tcp_port),
            udp: SocketAddr::new(self.bind, self.udp_port),
            tls: SocketAddr::new(self.bind, self.tls_port),
            quic: SocketAddr::new(self.bind, self.quic_port),
            extras: self
                .extras
                .iter()
                .map(|(kind, port)| (*kind, SocketAddr::new(self.bind, *port)))
                .collect(),
            srt_passphrase: self.srt_passphrase,
            shutdown_deadline: Duration::from_secs(5),
            mqtt: self.mqtt_url.map(|broker_url| MqttConfig {
                broker_url,
                ..MqttConfig::default()
            }),
            amqp: self.amqp_url.map(|broker_url| AmqpConfig {
                broker_url,
                ..AmqpConfig::default()
            }),
        };
        let listener = json_rpc_runtime::listen(std::sync::Arc::new(server), plan, crypto)
            .await
            .map_err(|error| BackendError::new(error.to_string()))?;
        Ok(Backend {
            instance_id: self.instance_id,
            listener,
            maintenance,
        })
    }

    fn validate_plan(&self) -> Result<(), BackendError> {
        for (index, (kind, _)) in self.extras.iter().enumerate() {
            if self.extras[..index]
                .iter()
                .any(|(earlier, _)| earlier == kind)
            {
                return Err(BackendError::new(format!("duplicate {kind:?}")));
            }
        }
        for (kind, _) in &self.extras {
            match kind {
                TransportKind::Tcp
                | TransportKind::Udp
                | TransportKind::Tls
                | TransportKind::Quic => {
                    return Err(BackendError::new(format!("{kind:?} uses a dedicated port")));
                }
                TransportKind::Mqtt
                | TransportKind::Amqp
                | TransportKind::WebSocketMqtt
                | TransportKind::WebSocketAmqp => {
                    return Err(BackendError::new(format!(
                        "{kind:?} is a broker URL on ListenPlan, not a bind address"
                    )));
                }
                _ => {}
            }
        }
        if !self.allow_ephemeral
            && (self.tcp_port == 0
                || self.udp_port == 0
                || self.tls_port == 0
                || self.quic_port == 0
                || self.extras.iter().any(|(_, port)| *port == 0))
        {
            return Err(BackendError::new("port 0 requires allow_ephemeral_ports"));
        }
        reject_collisions(&self.occupied_ports())?;
        reject_split_srt(&self.extras)?;
        reject_srt_passphrase(self.has_srt(), self.srt_passphrase.as_deref())?;
        if self.has_srt()
            && let Some(reason) = json_rpc_runtime::srt_unavailable()
        {
            return Err(BackendError::new(reason));
        }
        Ok(())
    }

    fn has_srt(&self) -> bool {
        self.extras
            .iter()
            .any(|(kind, _)| matches!(kind, TransportKind::Srt | TransportKind::WebSocketSrt))
    }

    fn occupied_ports(&self) -> Vec<(TransportKind, u16)> {
        let mut ports = vec![
            (TransportKind::Tcp, self.tcp_port),
            (TransportKind::Udp, self.udp_port),
            (TransportKind::Tls, self.tls_port),
            (TransportKind::Quic, self.quic_port),
        ];
        ports.extend(self.extras.iter().copied());
        ports
    }
}

fn extra_kind(key: &str) -> Option<TransportKind> {
    match key {
        "BACKEND_HTTP1_PORT" => Some(TransportKind::Http1),
        "BACKEND_HTTP3_PORT" => Some(TransportKind::Http3),
        "BACKEND_WS_TCP_PORT" => Some(TransportKind::WebSocketTcp),
        "BACKEND_WS_HTTP1_PORT" => Some(TransportKind::WebSocketHttp1),
        "BACKEND_WS_TLS_PORT" => Some(TransportKind::WebSocketTls),
        "BACKEND_WS_QUIC_PORT" => Some(TransportKind::WebSocketQuic),
        "BACKEND_WS_HTTP3_PORT" => Some(TransportKind::WebSocketHttp3),
        "BACKEND_SRT_PORT" => Some(TransportKind::Srt),
        "BACKEND_WS_SRT_PORT" => Some(TransportKind::WebSocketSrt),
        "BACKEND_SCTP_PORT" => Some(TransportKind::Sctp),
        "BACKEND_WS_SCTP_PORT" => Some(TransportKind::WebSocketSctp),
        "BACKEND_RTP_PORT" => Some(TransportKind::Rtp),
        "BACKEND_RUDP_PORT" => Some(TransportKind::Rudp),
        "BACKEND_UDPLITE_PORT" => Some(TransportKind::UdpLite),
        "BACKEND_DCCP_PORT" => Some(TransportKind::Dccp),
        "BACKEND_WS_UDP_PORT" => Some(TransportKind::WebSocketUdp),
        "BACKEND_WS_RTP_PORT" => Some(TransportKind::WebSocketRtp),
        "BACKEND_WS_RUDP_PORT" => Some(TransportKind::WebSocketRudp),
        "BACKEND_WS_UDPLITE_PORT" => Some(TransportKind::WebSocketUdpLite),
        "BACKEND_WS_DCCP_PORT" => Some(TransportKind::WebSocketDccp),
        "BACKEND_COAP_PORT" => Some(TransportKind::Coap),
        "BACKEND_WS_COAP_PORT" => Some(TransportKind::WebSocketCoap),
        _ => None,
    }
}

fn reject_collisions(ports: &[(TransportKind, u16)]) -> Result<(), BackendError> {
    let groups = [
        CollisionGroup::Tcp,
        CollisionGroup::Sctp,
        CollisionGroup::Udp,
        CollisionGroup::UdpLite,
        CollisionGroup::Dccp,
    ];
    for group in groups {
        if let Some(message) = group.collision(ports) {
            return Err(BackendError::new(message));
        }
    }
    Ok(())
}

enum CollisionGroup {
    Tcp,
    Sctp,
    Udp,
    UdpLite,
    Dccp,
}

impl CollisionGroup {
    fn kinds(self) -> Vec<TransportKind> {
        match self {
            Self::Tcp => vec![
                TransportKind::Tcp,
                TransportKind::Tls,
                TransportKind::Http1,
                TransportKind::WebSocketTcp,
                TransportKind::WebSocketHttp1,
                TransportKind::WebSocketTls,
            ],
            Self::Sctp => vec![TransportKind::Sctp, TransportKind::WebSocketSctp],
            Self::Udp => {
                let mut kinds = vec![
                    TransportKind::Udp,
                    TransportKind::Rtp,
                    TransportKind::Rudp,
                    TransportKind::WebSocketUdp,
                    TransportKind::WebSocketRtp,
                    TransportKind::WebSocketRudp,
                    TransportKind::Coap,
                    TransportKind::WebSocketCoap,
                    TransportKind::Quic,
                    TransportKind::Http3,
                    TransportKind::WebSocketQuic,
                    TransportKind::WebSocketHttp3,
                    TransportKind::Srt,
                    TransportKind::WebSocketSrt,
                ];
                if udp_lite_and_dccp_share_udp() {
                    kinds.extend([
                        TransportKind::UdpLite,
                        TransportKind::WebSocketUdpLite,
                        TransportKind::Dccp,
                        TransportKind::WebSocketDccp,
                    ]);
                }
                kinds
            }
            Self::UdpLite => vec![TransportKind::UdpLite, TransportKind::WebSocketUdpLite],
            Self::Dccp => vec![TransportKind::Dccp, TransportKind::WebSocketDccp],
        }
    }

    fn collision(self, ports: &[(TransportKind, u16)]) -> Option<String> {
        let mut seen: Vec<(TransportKind, u16)> = Vec::new();
        for kind in self.kinds() {
            let Some(port) = ports
                .iter()
                .find_map(|(candidate, port)| (*candidate == kind).then_some(*port))
            else {
                continue;
            };
            if port == 0 {
                continue;
            }
            if kind == TransportKind::WebSocketSrt
                && seen.iter().any(|(earlier, earlier_port)| {
                    *earlier == TransportKind::Srt && *earlier_port == port
                })
            {
                continue;
            }
            if let Some((earlier, _)) = seen.iter().find(|(_, earlier_port)| *earlier_port == port)
            {
                return Some(collision_message(*earlier, kind));
            }
            seen.push((kind, port));
        }
        None
    }
}

fn udp_lite_and_dccp_share_udp() -> bool {
    !cfg!(any(target_os = "linux", target_os = "android"))
}

fn collision_message(left: TransportKind, right: TransportKind) -> String {
    let pair = (left, right);
    if pair == (TransportKind::Tcp, TransportKind::Tls)
        || pair == (TransportKind::Tls, TransportKind::Tcp)
    {
        return "TCP port and TLS port are the same".to_owned();
    }
    if pair == (TransportKind::Udp, TransportKind::Quic)
        || pair == (TransportKind::Quic, TransportKind::Udp)
    {
        return "UDP port and QUIC port are the same".to_owned();
    }
    format!("{left:?} port and {right:?} port are the same")
}

fn reject_split_srt(extras: &[(TransportKind, u16)]) -> Result<(), BackendError> {
    let srt = extras
        .iter()
        .find_map(|(kind, port)| (*kind == TransportKind::Srt).then_some(*port));
    let ws = extras
        .iter()
        .find_map(|(kind, port)| (*kind == TransportKind::WebSocketSrt).then_some(*port));
    if let (Some(left), Some(right)) = (srt, ws)
        && left != right
    {
        return Err(BackendError::new("srt and ws-srt use one socket"));
    }
    Ok(())
}

fn reject_srt_passphrase(has_srt: bool, passphrase: Option<&str>) -> Result<(), BackendError> {
    if let Some(passphrase) = passphrase {
        let bytes = passphrase.as_bytes();
        if !(10..=79).contains(&bytes.len()) || bytes.contains(&0) {
            return Err(BackendError::new(SRT_PASSPHRASE_LEN));
        }
        if !has_srt {
            return Err(BackendError::new(SRT_PASSPHRASE_REQUIRES));
        }
    } else if has_srt {
        return Err(BackendError::new(SRT_PASSPHRASE_REQUIRED));
    }
    Ok(())
}

fn parse_port(key: &str, text: &str) -> Result<u16, BackendError> {
    text.parse::<u16>()
        .map_err(|_| BackendError::new(format!("{key} is not a u16")))
}

fn read_pem(key: &str, path: Option<&Path>) -> Result<Vec<u8>, BackendError> {
    let Some(path) = path else {
        return Err(BackendError::new(format!("{key} is required")));
    };
    std::fs::read(path).map_err(|error| BackendError::new(format!("{key}: {error}")))
}

fn nearest_dotenv(start: &Path) -> Option<PathBuf> {
    let mut dir = start.to_path_buf();
    loop {
        let candidate = dir.join(".env");
        if candidate.is_file() {
            return Some(candidate);
        }
        if !dir.pop() {
            return None;
        }
    }
}

fn read_dotenv(path: &Path) -> Result<String, BackendError> {
    let bytes = std::fs::read(path).map_err(|error| {
        BackendError::new(format!("failed to read {}: {error}", path.display()))
    })?;
    String::from_utf8(bytes)
        .map_err(|_| BackendError::new(format!("{} is not UTF-8", path.display())))
}

fn parse_dotenv(path: &Path, text: &str) -> Result<HashMap<String, String>, BackendError> {
    let mut values = HashMap::new();
    for line in text.split('\n') {
        let line = line.strip_suffix('\r').unwrap_or(line);
        let visible = line.trim_start();
        if visible.is_empty() || visible.starts_with('#') {
            continue;
        }
        let body = strip_export(visible);
        let Some((key, value)) = body.split_once('=') else {
            return Err(BackendError::new(format!("{} has no '='", path.display())));
        };
        let key = key.trim();
        if key.is_empty() {
            return Err(BackendError::new(format!(
                "{} has an empty key",
                path.display()
            )));
        }
        values.insert(key.to_owned(), unquote_dotenv(value));
    }
    Ok(values)
}

fn strip_export(visible: &str) -> &str {
    let Some(rest) = visible.strip_prefix("export") else {
        return visible;
    };
    let trimmed = rest.trim_start();
    if trimmed.len() == rest.len() {
        visible
    } else {
        trimmed
    }
}

fn unquote_dotenv(value: &str) -> String {
    let trimmed = value.trim();
    let quoted = trimmed.len() >= 2
        && ((trimmed.starts_with('"') && trimmed.ends_with('"'))
            || (trimmed.starts_with('\'') && trimmed.ends_with('\'')));
    if quoted {
        trimmed[1..trimmed.len() - 1].to_owned()
    } else {
        value.to_owned()
    }
}

fn process_unicode() -> HashMap<String, String> {
    let mut values = HashMap::new();
    for (key, value) in std::env::vars_os() {
        let Some(key) = key.to_str() else {
            continue;
        };
        let Some(value) = value.to_str() else {
            continue;
        };
        values.insert(key.to_owned(), value.to_owned());
    }
    values
}

/// Running backend. The instance id is a getter. It is not a JSON-RPC method.
pub struct Backend {
    instance_id: String,
    listener: ListenHandle,
    maintenance: Vec<Maintenance>,
}

impl Backend {
    /// Instance id stored by the builder. The default is `json-rpc-backend`.
    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }

    /// Local TCP address after the OS assigned port `0`.
    pub fn tcp_addr(&self) -> SocketAddr {
        self.listener.tcp_addr()
    }

    /// Local UDP address after the OS assigned port `0`.
    pub fn udp_addr(&self) -> SocketAddr {
        self.listener.udp_addr()
    }

    /// Local TLS address after the OS assigned port `0`.
    pub fn tls_addr(&self) -> SocketAddr {
        self.listener.tls_addr()
    }

    /// Local QUIC address after the OS assigned port `0`.
    pub fn quic_addr(&self) -> SocketAddr {
        self.listener.quic_addr()
    }

    /// Local address of a kind that was requested and started.
    ///
    /// [`TransportKind::Tcp`], [`TransportKind::Udp`], [`TransportKind::Tls`],
    /// and [`TransportKind::Quic`] match [`Self::tcp_addr`], [`Self::udp_addr`],
    /// [`Self::tls_addr`], and [`Self::quic_addr`]. An unrequested kind is `None`.
    pub fn listener_addr(&self, kind: TransportKind) -> Option<SocketAddr> {
        self.listener.listener_addr(kind)
    }

    /// Wait for Ctrl-C, stop scheduling maintenance, and close the listeners.
    ///
    /// # Errors
    ///
    /// The Ctrl-C watcher failed. The listeners are still closed.
    pub async fn run(self) -> Result<(), BackendError> {
        let Backend {
            listener,
            maintenance,
            instance_id: _,
        } = self;
        let mut failure = None;
        drive(listener, maintenance, async {
            if let Err(error) = tokio::signal::ctrl_c().await {
                failure = Some(error.to_string());
            }
        })
        .await;
        match failure {
            Some(message) => Err(BackendError::new(message)),
            None => Ok(()),
        }
    }

    /// Wait for `stop`, stop scheduling maintenance, and close the listeners.
    ///
    /// Each stored maintenance task sleeps for its interval and then runs once.
    /// After `stop` completes, a new run is not started. A run already in
    /// progress may finish. `close` runs after those tasks return.
    pub async fn run_until<F>(self, stop: F)
    where
        F: Future<Output = ()>,
    {
        let Backend {
            listener,
            maintenance,
            instance_id: _,
        } = self;
        drive(listener, maintenance, stop).await;
    }
}

impl std::fmt::Debug for BackendBuilder {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("BackendBuilder")
            .field("bind", &self.bind)
            .field("tcp_port", &self.tcp_port)
            .field("udp_port", &self.udp_port)
            .field("tls_port", &self.tls_port)
            .field("quic_port", &self.quic_port)
            .field("cert_file", &self.cert_file)
            .field("key_file", &self.key_file)
            .field("instance_id", &self.instance_id)
            .field("allow_ephemeral", &self.allow_ephemeral)
            .field("plugins", &self.plugins.len())
            .field("extras", &self.extras)
            .field("srt_passphrase", &self.srt_passphrase.is_some())
            .field("mqtt_url", &self.mqtt_url.as_ref().map(|_| "<redacted>"))
            .field("amqp_url", &self.amqp_url.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

impl std::fmt::Debug for Backend {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Backend")
            .field("instance_id", &self.instance_id)
            .field("tcp_addr", &self.listener.tcp_addr())
            .field("udp_addr", &self.listener.udp_addr())
            .field("tls_addr", &self.listener.tls_addr())
            .field("quic_addr", &self.listener.quic_addr())
            .finish()
    }
}

async fn drive<F>(listener: ListenHandle, maintenance: Vec<Maintenance>, stop: F)
where
    F: Future<Output = ()>,
{
    let (tx, rx) = tokio::sync::watch::channel(false);
    let mut tasks = tokio::task::JoinSet::new();
    for job in maintenance {
        let mut stop_rx = rx.clone();
        tasks.spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    changed = stop_rx.changed() => {
                        if changed.is_err() || *stop_rx.borrow() {
                            break;
                        }
                    }
                    () = tokio::time::sleep(job.interval()) => {
                        if *stop_rx.borrow() {
                            break;
                        }
                        job.run().await;
                    }
                }
            }
        });
    }
    drop(rx);
    stop.await;
    let _ = tx.send(true);
    while tasks.join_next().await.is_some() {}
    listener.close().await;
}

#[cfg(test)]
mod tests {
    use std::{
        ffi::OsString,
        net::IpAddr,
        path::PathBuf,
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicU64, Ordering},
        },
    };

    use json_rpc_client::RpcClient;
    use json_rpc_runtime::{MqttConfig, TransportKind};
    use json_rpc_server::{
        BoxedPlugin, FromSettings, PluginError, PluginHandle, RpcServer, ServerPlugin,
    };
    use json_rpc_tcp::{Http1ClientTransport, TcpClientTransport};
    use serde_json::json;

    use super::{BackendBuilder, DEFAULT_INSTANCE_ID};

    #[test]
    fn backend_port_fills_tcp_and_udp_only() {
        let builder = BackendBuilder::from_env_pairs([
            ("BACKEND_BIND", "0.0.0.0"),
            ("BACKEND_PORT", "9000"),
            ("BACKEND_TCP_PORT", "9001"),
            ("BACKEND_TLS_PORT", "9443"),
            ("BACKEND_ID", "edge"),
        ])
        .unwrap();
        assert_eq!(builder.bind, "0.0.0.0".parse::<IpAddr>().unwrap());
        assert_eq!(builder.tcp_port, 9001);
        assert_eq!(builder.udp_port, 9000);
        assert_eq!(builder.tls_port, 9443);
        assert_eq!(builder.quic_port, 8443);
        assert_eq!(builder.instance_id, "edge");
    }

    #[test]
    fn mqtt_port_is_not_a_broker_url() {
        for key in [
            "BACKEND_MQTT_PORT",
            "BACKEND_AMQP_PORT",
            "BACKEND_WS_MQTT_PORT",
            "BACKEND_WS_AMQP_PORT",
        ] {
            let error = BackendBuilder::from_env_pairs([(key, "1883")]).unwrap_err();
            let text = error.to_string();
            assert_eq!(text, format!("{key} is a port, not a broker URL"));
            assert!(!text.contains("gateway"), "{text}");
        }
    }

    #[test]
    fn whitespace_only_is_empty_and_unread_keys_are_ignored() {
        let error = BackendBuilder::from_env_pairs([("BACKEND_MQTT_PORT", "   ")]).unwrap_err();
        let text = error.to_string();
        assert!(text.contains("BACKEND_MQTT_PORT"));
        assert!(text.contains("empty"));
        assert!(!text.contains("gateway"));

        let error = BackendBuilder::from_env_pairs([("BACKEND_PORT", "nope")]).unwrap_err();
        assert!(error.to_string().contains("BACKEND_PORT"));

        let error =
            BackendBuilder::from_env_pairs([("BACKEND_SRT_PASSPHRASE", "   ")]).unwrap_err();
        let text = error.to_string();
        assert!(text.contains("BACKEND_SRT_PASSPHRASE"), "{text}");
        assert!(text.contains("is empty"), "{text}");

        let builder = BackendBuilder::from_env_pairs([
            ("BACKEND_NOT_A_LISTENER", "   "),
            ("BACKEND_RTP_PORT", "1"),
            ("NOT_A_BACKEND", ""),
        ])
        .unwrap();
        assert_eq!(builder.instance_id, DEFAULT_INSTANCE_ID);
        assert_eq!(builder.tcp_port, 8081);
        assert!(builder.extras.contains(&(TransportKind::Rtp, 1)));
    }

    #[test]
    fn coap_ports_are_listeners_and_mqtt_port_is_not_a_url() {
        let builder = BackendBuilder::from_env_pairs([
            ("BACKEND_COAP_PORT", "5683"),
            ("BACKEND_WS_COAP_PORT", "5684"),
        ])
        .unwrap();
        assert!(builder.extras.contains(&(TransportKind::Coap, 5683)));
        assert!(
            builder
                .extras
                .contains(&(TransportKind::WebSocketCoap, 5684))
        );

        let error = BackendBuilder::from_env_pairs([("BACKEND_MQTT_PORT", "1883")]).unwrap_err();
        let text = error.to_string();
        assert!(text.contains("BACKEND_MQTT_PORT"), "{text}");
        assert!(!text.contains("gateway"), "{text}");
        assert_eq!(text, "BACKEND_MQTT_PORT is a port, not a broker URL");
    }

    #[test]
    fn broker_url_spaces_are_empty_and_a_missing_key_starts_nothing() {
        let error = BackendBuilder::from_env_pairs([("BACKEND_MQTT_URL", "   ")]).unwrap_err();
        assert_eq!(error.to_string(), "BACKEND_MQTT_URL is empty");
        let error = BackendBuilder::from_env_pairs([("BACKEND_AMQP_URL", " \t ")]).unwrap_err();
        assert_eq!(error.to_string(), "BACKEND_AMQP_URL is empty");

        let builder = BackendBuilder::from_env_pairs([("BACKEND_ID", "edge")]).unwrap();
        assert!(builder.mqtt_url.is_none());
        assert!(builder.amqp_url.is_none());
        let text = format!("{builder:?}");
        assert!(!text.contains("127.0.0.1:1883"), "{text}");
        assert!(!text.contains("guest"), "{text}");
        assert!(!text.contains("mqtt://"), "{text}");
        assert!(!text.contains("amqp://"), "{text}");

        let builder = BackendBuilder::from_env_pairs([(
            "BACKEND_MQTT_URL",
            "mqtt://user:secret@broker.example:9",
        )])
        .unwrap();
        assert_eq!(
            builder.mqtt_url.as_deref(),
            Some("mqtt://user:secret@broker.example:9")
        );
        assert!(builder.amqp_url.is_none());
        let text = format!("{builder:?}");
        assert!(text.contains("<redacted>"), "{text}");
        assert!(!text.contains("secret"), "{text}");
        assert!(!text.contains("mqtt://"), "{text}");
        assert!(!text.contains("broker.example"), "{text}");
        let config = MqttConfig {
            broker_url: builder.mqtt_url.clone().unwrap(),
            ..MqttConfig::default()
        };
        let rendered = format!("{config:?}");
        assert!(rendered.contains("<redacted>"), "{rendered}");
        assert!(!rendered.contains("secret"), "{rendered}");
        assert!(!rendered.contains("mqtt://"), "{rendered}");
        assert!(!rendered.contains("broker.example"), "{rendered}");
        assert!(!rendered.contains("guest"), "{rendered}");
    }

    #[cfg(unix)]
    #[test]
    fn non_unicode_is_an_error_only_for_a_key_this_commit_reads() {
        let value = non_unicode();
        let error =
            BackendBuilder::from_env_pairs([(OsString::from("BACKEND_BIND"), value)]).unwrap_err();
        assert!(error.to_string().contains("BACKEND_BIND"));
        assert!(error.to_string().contains("Unicode"));

        let passphrase = non_unicode();
        let error = BackendBuilder::from_env_pairs([(
            OsString::from("BACKEND_SRT_PASSPHRASE"),
            passphrase,
        )])
        .unwrap_err();
        let text = error.to_string();
        assert!(text.contains("BACKEND_SRT_PASSPHRASE"), "{text}");
        assert!(text.contains("is not Unicode"), "{text}");

        let ignored = non_unicode();
        let builder =
            BackendBuilder::from_env_pairs([(OsString::from("BACKEND_NOT_A_LISTENER"), ignored)])
                .unwrap();
        assert_eq!(builder.instance_id, DEFAULT_INSTANCE_ID);
    }

    #[cfg(unix)]
    fn non_unicode() -> OsString {
        std::os::unix::ffi::OsStringExt::from_vec(vec![0xff])
    }

    struct FlagPlugin {
        flag: Arc<AtomicBool>,
    }

    impl ServerPlugin for FlagPlugin {
        const NAME: &'static str = "flag";

        async fn install(self, _server: &RpcServer) -> Result<PluginHandle, PluginError> {
            self.flag.store(true, Ordering::Relaxed);
            Ok(PluginHandle::new())
        }
    }

    struct PingPlugin;

    impl ServerPlugin for PingPlugin {
        const NAME: &'static str = "ping";

        async fn install(self, server: &RpcServer) -> Result<PluginHandle, PluginError> {
            server
                .register("ping_plugin", |_params| async { Ok(json!("pong")) })
                .map_err(PluginError::Registration)?;
            Ok(PluginHandle::new())
        }
    }

    #[derive(FromSettings)]
    #[settings(prefix = "GREETING_")]
    struct GreetingPlugin {
        text: String,
    }

    impl ServerPlugin for GreetingPlugin {
        const NAME: &'static str = "greeting";

        async fn install(self, server: &RpcServer) -> Result<PluginHandle, PluginError> {
            let text = self.text;
            server
                .register("greeting.say", move |_params| {
                    let text = text.clone();
                    async move { Ok(json!(text)) }
                })
                .map_err(PluginError::Registration)?;
            Ok(PluginHandle::new())
        }
    }

    #[derive(FromSettings)]
    struct NeedsKey {
        #[setting(key = "JSON_RPC_BACKEND_TEST_UNSET_KEY")]
        value: String,
    }

    impl ServerPlugin for NeedsKey {
        const NAME: &'static str = "needs-key";

        async fn install(self, _server: &RpcServer) -> Result<PluginHandle, PluginError> {
            let _ = self.value;
            Ok(PluginHandle::new())
        }
    }

    const GREETING_ENV: &str = "\
BACKEND_ID=first
BACKEND_ID=from-file
# comment
export GREETING_TEXT=\"hello\"
";

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let seq = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "json-rpc-backend-dotenv-{}-{seq}",
                std::process::id()
            ));
            std::fs::create_dir(&path).unwrap();
            Self { path }
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }

    fn empty_pairs() -> std::iter::Empty<(&'static str, &'static str)> {
        std::iter::empty()
    }

    #[tokio::test]
    async fn missing_pem_fails_before_install() {
        let flag = Arc::new(AtomicBool::new(false));
        let error = BackendBuilder::new()
            .plugin(BoxedPlugin::new(FlagPlugin {
                flag: Arc::clone(&flag),
            }))
            .build()
            .await
            .unwrap_err();
        let text = error.to_string();
        assert!(
            text.contains("BACKEND_TLS_CERT_FILE") || text.contains("BACKEND_TLS_KEY_FILE"),
            "{text}"
        );
        assert!(!flag.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn equal_tcp_and_tls_ports_fail_before_a_socket() {
        let error = BackendBuilder::new()
            .tcp(8081)
            .tls(8081)
            .build()
            .await
            .unwrap_err();
        let text = error.to_string();
        assert!(text.contains("TLS"), "{text}");
        assert!(!text.contains("BACKEND_TLS_CERT_FILE"), "{text}");
    }

    #[tokio::test]
    async fn equal_udp_and_quic_ports_fail_before_a_socket() {
        let error = BackendBuilder::new()
            .udp(8081)
            .quic(8081)
            .build()
            .await
            .unwrap_err();
        let text = error.to_string();
        assert!(text.contains("QUIC"), "{text}");
        assert!(!text.contains("BACKEND_TLS_CERT_FILE"), "{text}");
    }

    #[tokio::test]
    async fn equal_nonzero_ports_stay_rejected_when_ephemeral_ports_are_allowed() {
        let error = BackendBuilder::new()
            .allow_ephemeral_ports()
            .tcp(9)
            .tls(9)
            .build()
            .await
            .unwrap_err();
        let text = error.to_string();
        assert!(text.contains("TLS"), "{text}");
        assert!(!text.contains("BACKEND_TLS_CERT_FILE"), "{text}");
    }

    #[tokio::test]
    async fn port_zero_without_the_flag_fails_before_pem() {
        let error = BackendBuilder::new().tcp(0).build().await.unwrap_err();
        let text = error.to_string();
        assert!(text.contains("allow_ephemeral_ports"), "{text}");
        assert!(!text.contains("BACKEND_TLS_CERT_FILE"), "{text}");
    }

    #[tokio::test]
    async fn duplicate_plugin_method_fails_before_listen() {
        let files = TempPem::generate();
        let error = BackendBuilder::new()
            .tcp(19081)
            .udp(19082)
            .tls(19443)
            .quic(19444)
            .tls_files(&files.cert, &files.key)
            .plugin(BoxedPlugin::new(PingPlugin))
            .plugin(BoxedPlugin::new(PingPlugin))
            .build()
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("method is already registered"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn ephemeral_tcp_answers_ping_plugin_and_run_until_closes() {
        let files = TempPem::generate();
        let backend = BackendBuilder::new()
            .allow_ephemeral_ports()
            .tcp(0)
            .udp(0)
            .tls(0)
            .quic(0)
            .tls_files(&files.cert, &files.key)
            .plugin(BoxedPlugin::new(PingPlugin))
            .build()
            .await
            .unwrap();
        assert_eq!(backend.instance_id(), DEFAULT_INSTANCE_ID);
        let tcp_addr = backend.tcp_addr();
        assert_ne!(tcp_addr.port(), 0);
        {
            let transport = TcpClientTransport::connect(tcp_addr).await.unwrap();
            let client = RpcClient::new(transport);
            let value = client.request_value("ping_plugin", None).await.unwrap();
            assert_eq!(value, json!("pong"));
        }
        backend.run_until(std::future::ready(())).await;
        let again = TcpClientTransport::connect(tcp_addr).await;
        assert!(again.is_err());
    }

    #[tokio::test]
    async fn duplicate_http1_fails_before_install() {
        let flag = Arc::new(AtomicBool::new(false));
        let error = BackendBuilder::new()
            .transport(TransportKind::Http1, 9)
            .transport(TransportKind::Http1, 10)
            .plugin(BoxedPlugin::new(FlagPlugin {
                flag: Arc::clone(&flag),
            }))
            .build()
            .await
            .unwrap_err();
        let text = error.to_string();
        assert!(text.contains("duplicate"), "{text}");
        assert!(!flag.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn transport_tcp_fails_before_pem() {
        let error = BackendBuilder::new()
            .transport(TransportKind::Tcp, 9)
            .build()
            .await
            .unwrap_err();
        let text = error.to_string();
        assert!(text.contains("dedicated"), "{text}");
        assert!(!text.contains("BACKEND_TLS_CERT_FILE"), "{text}");
    }

    #[tokio::test]
    async fn http1_on_the_tcp_port_fails_before_pem() {
        let error = BackendBuilder::new()
            .transport(TransportKind::Http1, 8081)
            .build()
            .await
            .unwrap_err();
        let text = error.to_string();
        assert!(text.contains("Http1"), "{text}");
        assert!(!text.contains("BACKEND_TLS_CERT_FILE"), "{text}");
    }

    #[tokio::test]
    async fn srt_passphrase_and_split_ports_fail_before_a_socket() {
        let short = BackendBuilder::new()
            .srt_passphrase("short")
            .build()
            .await
            .unwrap_err();
        let text = short.to_string();
        assert!(text.contains("10 to 79"), "{text}");
        assert!(!text.contains("BACKEND_TLS_CERT_FILE"), "{text}");

        let missing = BackendBuilder::new()
            .srt_passphrase("0123456789abcdef")
            .build()
            .await
            .unwrap_err();
        assert!(
            missing
                .to_string()
                .contains("requires an srt or ws-srt listener"),
            "{missing}"
        );

        let split = BackendBuilder::new()
            .transport(TransportKind::Srt, 7000)
            .transport(TransportKind::WebSocketSrt, 7001)
            .srt_passphrase("0123456789abcdef")
            .build()
            .await
            .unwrap_err();
        let text = split.to_string();
        assert!(text.contains("one socket"), "{text}");
        assert!(!text.contains("BACKEND_TLS_CERT_FILE"), "{text}");
    }

    #[tokio::test]
    async fn srt_without_the_feature_fails_before_install() {
        // Runtime `default` links libsrt. The refusal applies only when that
        // link is absent: install must not run.
        let Some(reason) = json_rpc_runtime::srt_unavailable() else {
            return;
        };
        let files = TempPem::generate();
        let flag = Arc::new(AtomicBool::new(false));
        let error = BackendBuilder::new()
            .allow_ephemeral_ports()
            .transport(TransportKind::Srt, 0)
            .srt_passphrase("0123456789abcdef")
            .tls_files(&files.cert, &files.key)
            .plugin(BoxedPlugin::new(FlagPlugin {
                flag: Arc::clone(&flag),
            }))
            .build()
            .await
            .unwrap_err();
        let text = error.to_string();
        assert!(text.contains("libsrt"), "{text}");
        assert!(text.contains(&reason), "{text}");
        assert!(!flag.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn http1_answers_ping_and_health_and_coap_binds() {
        let files = TempPem::generate();
        let backend = BackendBuilder::new()
            .allow_ephemeral_ports()
            .tcp(0)
            .udp(0)
            .tls(0)
            .quic(0)
            .transport(TransportKind::Http1, 0)
            .transport(TransportKind::Coap, 0)
            .tls_files(&files.cert, &files.key)
            .plugin(BoxedPlugin::new(PingPlugin))
            .build()
            .await
            .unwrap();
        let http_addr = backend.listener_addr(TransportKind::Http1).unwrap();
        let coap_addr = backend.listener_addr(TransportKind::Coap).unwrap();
        assert_ne!(http_addr.port(), 0);
        assert_ne!(coap_addr.port(), 0);
        assert!(backend.listener_addr(TransportKind::Rtp).is_none());
        {
            let transport = Http1ClientTransport::connect(http_addr).await.unwrap();
            let client = RpcClient::new(transport);
            let value = client.request_value("ping_plugin", None).await.unwrap();
            assert_eq!(value, json!("pong"));
        }
        let health = tokio::task::spawn_blocking(move || http_get(http_addr, "/healthz"))
            .await
            .expect("health request");
        assert!(health.contains("200"), "{health}");
        let metrics = tokio::task::spawn_blocking(move || http_get(http_addr, "/metrics"))
            .await
            .expect("metrics request");
        assert!(
            metrics.contains("json_rpc_runtime_streams_opened"),
            "{metrics}"
        );
        backend.run_until(std::future::ready(())).await;
        let again = std::net::TcpStream::connect(http_addr);
        assert!(again.is_err());
    }

    #[tokio::test]
    async fn sctp_follows_kernel_availability() {
        let files = TempPem::generate();
        let built = BackendBuilder::new()
            .allow_ephemeral_ports()
            .tcp(0)
            .udp(0)
            .tls(0)
            .quic(0)
            .transport(TransportKind::Sctp, 0)
            .tls_files(&files.cert, &files.key)
            .build()
            .await;
        match json_rpc_tcp::sctp_unavailable() {
            Some(reason) => {
                let error = built.expect_err("SCTP is not available");
                assert!(error.to_string().contains(reason), "{error}");
            }
            None => {
                let backend = built.expect("SCTP listener");
                assert!(backend.listener_addr(TransportKind::Sctp).is_some());
                backend.run_until(std::future::ready(())).await;
            }
        }
    }

    fn http_get(addr: std::net::SocketAddr, path: &str) -> String {
        use std::io::{Read, Write};
        let mut socket = std::net::TcpStream::connect(addr).unwrap();
        socket
            .set_read_timeout(Some(std::time::Duration::from_secs(2)))
            .unwrap();
        let request =
            format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
        socket.write_all(request.as_bytes()).unwrap();
        let mut received = Vec::new();
        let mut chunk = [0_u8; 2048];
        loop {
            match socket.read(&mut chunk) {
                Ok(0) => break,
                Ok(read) => received.extend_from_slice(&chunk[..read]),
                Err(error)
                    if error.kind() == std::io::ErrorKind::WouldBlock
                        || error.kind() == std::io::ErrorKind::TimedOut =>
                {
                    break;
                }
                Err(error) => panic!("{error}"),
            }
        }
        String::from_utf8_lossy(&received).into_owned()
    }

    struct TempPem {
        cert: PathBuf,
        key: PathBuf,
    }

    impl TempPem {
        fn generate() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let seq = NEXT.fetch_add(1, Ordering::Relaxed);
            let identity =
                rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
            let dir = std::env::temp_dir();
            let cert = dir.join(format!(
                "json-rpc-backend-{}-{seq}.crt.pem",
                std::process::id()
            ));
            let key = dir.join(format!(
                "json-rpc-backend-{}-{seq}.key.pem",
                std::process::id()
            ));
            std::fs::write(&cert, identity.cert.pem()).unwrap();
            std::fs::write(&key, identity.key_pair.serialize_pem()).unwrap();
            Self { cert, key }
        }
    }

    impl Drop for TempPem {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.cert);
            let _ = std::fs::remove_file(&self.key);
        }
    }

    #[test]
    fn missing_dotenv_matches_from_env_pairs_and_from_dotenv_is_ok() {
        let dir = TempDir::new();
        let from_file =
            BackendBuilder::from_dotenv_at(&dir.path, [("BACKEND_ID", "kept")]).unwrap();
        let from_pairs = BackendBuilder::from_env_pairs([("BACKEND_ID", "kept")]).unwrap();
        assert_eq!(format!("{from_file:?}"), format!("{from_pairs:?}"));
        BackendBuilder::from_dotenv().unwrap();
    }

    #[tokio::test]
    async fn dotenv_plugin_answers_greeting_say() {
        let dir = TempDir::new();
        std::fs::write(dir.path.join(".env"), GREETING_ENV).unwrap();
        let builder = BackendBuilder::from_dotenv_at(&dir.path, empty_pairs()).unwrap();
        let debug = format!("{builder:?}");
        assert!(debug.contains("from-file"), "{debug}");
        assert!(debug.contains("plugins: 0"), "{debug}");
        let builder = builder.plugin_from_env::<GreetingPlugin>().unwrap();
        let debug = format!("{builder:?}");
        assert!(debug.contains("plugins: 1"), "{debug}");
        greeting_answers(builder, "hello").await;

        let dir = TempDir::new();
        std::fs::write(dir.path.join(".env"), GREETING_ENV).unwrap();
        let builder = BackendBuilder::from_dotenv_at(
            &dir.path,
            [
                ("BACKEND_ID", "from-process"),
                ("GREETING_TEXT", "from-process"),
            ],
        )
        .unwrap();
        let debug = format!("{builder:?}");
        assert!(debug.contains("from-process"), "{debug}");
        assert!(!debug.contains("from-file"), "{debug}");
        let builder = builder.plugin_from_env::<GreetingPlugin>().unwrap();
        greeting_answers(builder, "from-process").await;
    }

    #[test]
    fn missing_plugin_key_names_the_plugin_and_hides_the_value() {
        let error = BackendBuilder::new()
            .plugin_from_env::<NeedsKey>()
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "configuring needs-key plugin: JSON_RPC_BACKEND_TEST_UNSET_KEY is required"
        );

        let dir = TempDir::new();
        std::fs::write(
            dir.path.join(".env"),
            "JSON_RPC_BACKEND_TEST_UNSET_KEY=   \nLEAK=hunter2\n",
        )
        .unwrap();
        let error = BackendBuilder::from_dotenv_at(&dir.path, empty_pairs())
            .unwrap()
            .plugin_from_env::<NeedsKey>()
            .unwrap_err();
        let text = error.to_string();
        assert_eq!(
            text,
            "configuring needs-key plugin: JSON_RPC_BACKEND_TEST_UNSET_KEY is required"
        );
        assert!(!text.contains("hunter2"), "{text}");
    }

    #[test]
    fn dotenv_walks_to_the_parent_and_rejects_a_bad_file() {
        let root = TempDir::new();
        let child = root.path.join("child");
        std::fs::create_dir(&child).unwrap();
        std::fs::write(root.path.join(".env"), "BACKEND_ID=parent-id\n").unwrap();
        let builder = BackendBuilder::from_dotenv_at(&child, empty_pairs()).unwrap();
        assert!(format!("{builder:?}").contains("parent-id"));

        std::fs::write(child.join(".env"), "BACKEND_ID=child-id\n").unwrap();
        let builder = BackendBuilder::from_dotenv_at(&child, empty_pairs()).unwrap();
        let text = format!("{builder:?}");
        assert!(text.contains("child-id"), "{text}");
        assert!(!text.contains("parent-id"), "{text}");

        let error = BackendBuilder::from_dotenv_at(&child, [("BACKEND_ID", "")]).unwrap_err();
        assert!(error.to_string().contains("BACKEND_ID is empty"), "{error}");

        let file = root.path.join("not-a-dir");
        std::fs::write(&file, "x").unwrap();
        let error = BackendBuilder::from_dotenv_at(&file, empty_pairs()).unwrap_err();
        assert!(error.to_string().contains("directory"), "{error}");

        let blocked = child.join(".env");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            std::fs::write(&blocked, b"BACKEND_ID=hidden\n").unwrap();
            let mut perms = std::fs::metadata(&blocked).unwrap().permissions();
            perms.set_mode(0o000);
            std::fs::set_permissions(&blocked, perms).unwrap();
            let error = BackendBuilder::from_dotenv_at(&child, empty_pairs());
            let mut perms = std::fs::metadata(&blocked).unwrap().permissions();
            perms.set_mode(0o644);
            std::fs::set_permissions(&blocked, perms).unwrap();
            let error = error.unwrap_err();
            let text = error.to_string();
            assert!(text.contains(".env"), "{text}");
            assert!(!text.contains("hidden"), "{text}");
        }

        std::fs::write(&blocked, b"\xff").unwrap();
        let error = BackendBuilder::from_dotenv_at(&child, empty_pairs()).unwrap_err();
        assert!(error.to_string().contains(".env"), "{error}");

        std::fs::write(&blocked, "NOEQUALS\n").unwrap();
        let error = BackendBuilder::from_dotenv_at(&child, empty_pairs()).unwrap_err();
        assert!(error.to_string().contains(".env"), "{error}");

        std::fs::write(&blocked, "=value\n").unwrap();
        let error = BackendBuilder::from_dotenv_at(&child, empty_pairs()).unwrap_err();
        assert!(error.to_string().contains(".env"), "{error}");
    }

    async fn greeting_answers(builder: BackendBuilder, expected: &str) {
        let files = TempPem::generate();
        let backend = builder
            .allow_ephemeral_ports()
            .tcp(0)
            .udp(0)
            .tls(0)
            .quic(0)
            .tls_files(&files.cert, &files.key)
            .build()
            .await
            .unwrap();
        let tcp_addr = backend.tcp_addr();
        let value = {
            let transport = TcpClientTransport::connect(tcp_addr).await.unwrap();
            let client = RpcClient::new(transport);
            client.request_value("greeting.say", None).await.unwrap()
        };
        assert_eq!(value, json!(expected));
        backend.run_until(std::future::ready(())).await;
        let again = TcpClientTransport::connect(tcp_addr).await;
        assert!(again.is_err());
    }
}
