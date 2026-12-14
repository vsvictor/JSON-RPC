//! Process configuration.

use std::collections::HashMap;
use std::ffi::OsStr;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use json_rpc::{
    ClientLimits, ClientLivenessConfig, Dialect, DialectPreference, DialectSet, Feature,
    FeatureSet, ReconnectPolicy, TcpCongestion, TcpProfile, TransportKind,
};

/// Process settings read before the session starts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProcessConfig {
    /// Dialect offer. The default offers `"4.0"` and is not [`DialectPreference::StayV2`].
    pub dialect: DialectPreference,
    /// Deadline for one call.
    ///
    /// `JSON_RPC_REQUEST_TIMEOUT_MS` overrides it. The default is 30 seconds.
    pub request_timeout: Duration,
    /// Queue and in-flight caps.
    ///
    /// `JSON_RPC_OUTBOUND_QUEUE`, `JSON_RPC_MAX_IN_FLIGHT`, and
    /// `JSON_RPC_STREAM_BUFFER` override the three fields. The defaults are
    /// 64, 256, and 32.
    pub limits: ClientLimits,
    /// Transports named by `JSON_RPC_TRANSPORT`. The default is `tcp` and `http1`.
    pub transports: Vec<TransportKind>,
    /// Bind addresses from `JSON_RPC_BIND`. The default is `127.0.0.1`.
    pub bind: Vec<IpAddr>,
    /// Host names from `JSON_RPC_HOST`. The default is `localhost`.
    pub hosts: Vec<String>,
    /// Certificate path from `JSON_RPC_CERT`. Absent keeps the pair in memory.
    pub cert_path: Option<PathBuf>,
    /// Private key path from `JSON_RPC_KEY`.
    pub key_path: Option<PathBuf>,
    /// CA path from `JSON_RPC_CA`.
    pub ca_path: Option<PathBuf>,
    /// TLS name from `JSON_RPC_SERVER_NAME`. Absent lets the command use the host.
    pub server_name: Option<String>,
    /// Missed pongs from `JSON_RPC_MAX_MISSED_PONGS`. The default is 3.
    pub max_missed_pongs: u32,
    /// Ping interval from `JSON_RPC_PING_FREQUENCY_MS`.
    ///
    /// A missing or empty variable stays `None`. A positive number of
    /// milliseconds becomes `Some`. Zero is rejected.
    pub ping_frequency: Option<Duration>,
    /// Reconnect pause from `JSON_RPC_RECONNECT_COOLDOWN_MS`. The default is zero.
    pub reconnect_pause: Duration,
    /// `JSON_RPC_TCP_NODELAY`. The default is `true`.
    pub tcp_no_delay: bool,
    /// `JSON_RPC_TCP_CONGESTION`. The default is [`TcpCongestion::Cubic`].
    pub tcp_congestion: TcpCongestion,
    /// `JSON_RPC_TCP_FASTOPEN`. The default is `true`.
    pub tcp_fast_open: bool,
    /// `JSON_RPC_UDP_RETRANSMIT_MS`. The default is 50 milliseconds.
    pub udp_retransmit: Duration,
    /// `JSON_RPC_UDP_MAX_RETRANSMITS`. The default is 5. Zero stays zero.
    pub udp_max_retransmits: u32,
    /// `JSON_RPC_MQTT_OPERATION_TIMEOUT_MS`. The default is 10 seconds.
    pub mqtt_operation_timeout: Duration,
    /// `JSON_RPC_AMQP_OPERATION_TIMEOUT_MS`. The default is 10 seconds.
    pub amqp_operation_timeout: Duration,
}

impl Default for ProcessConfig {
    fn default() -> Self {
        Self {
            dialect: default_dialect(),
            request_timeout: Duration::from_secs(30),
            limits: ClientLimits {
                outbound_queue_capacity: 64,
                max_in_flight_requests: 256,
                stream_buffer: 32,
            },
            transports: vec![TransportKind::Tcp, TransportKind::Http1],
            bind: vec![IpAddr::from([127, 0, 0, 1])],
            hosts: vec!["localhost".to_owned()],
            cert_path: None,
            key_path: None,
            ca_path: None,
            server_name: None,
            max_missed_pongs: 3,
            ping_frequency: None,
            reconnect_pause: Duration::ZERO,
            tcp_no_delay: true,
            tcp_congestion: TcpCongestion::Cubic,
            tcp_fast_open: true,
            udp_retransmit: Duration::from_millis(50),
            udp_max_retransmits: 5,
            mqtt_operation_timeout: Duration::from_secs(10),
            amqp_operation_timeout: Duration::from_secs(10),
        }
    }
}

/// The dialect field cannot be read. Startup stops on this error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError {
    message: String,
}

impl ConfigError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for ConfigError {}

fn default_dialect() -> DialectPreference {
    DialectPreference::Offer {
        dialects: DialectSet::only(Dialect::V4),
        features: FeatureSet::default(),
    }
}

impl ProcessConfig {
    /// Read process settings from the environment.
    ///
    /// A missing or empty variable keeps [`Self::default`]. `JSON_RPC_DIALECT`
    /// uses [`Self::parse_dialect`]. The other variables are positive integers
    /// with no sign and no spaces inside the digits:
    /// `JSON_RPC_REQUEST_TIMEOUT_MS`, `JSON_RPC_OUTBOUND_QUEUE`,
    /// `JSON_RPC_MAX_IN_FLIGHT`, and `JSON_RPC_STREAM_BUFFER`.
    /// `JSON_RPC_PING_FREQUENCY_MS` is the same kind of positive integer.
    /// It sets [`Self::ping_frequency`]. A missing or empty value stays `None`.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] when the dialect text is invalid, or a number is zero,
    /// signed, fractional, not an integer, or too large for `u64` milliseconds
    /// or `usize`. An invalid value stays an error and does not become the default.
    ///
    /// # Examples
    ///
    /// ```
    /// use json_rpc_config::ProcessConfig;
    /// let config = ProcessConfig::from_env()?;
    /// # let _ = config;
    /// # Ok::<(), json_rpc_config::ConfigError>(())
    /// ```
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_lookup(|name| match std::env::var(name) {
            Ok(value) => Ok(Some(value)),
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(std::env::VarError::NotUnicode(_)) => {
                Err(ConfigError::new(format!("{name} is not Unicode")))
            }
        })
    }

    /// Read the nearest `.env`, then let process variables replace it.
    ///
    /// Search starts at the current directory and walks to parents. A missing
    /// file is not an error. A process variable wins, including an empty string.
    /// After the merge, an empty value keeps the field default.
    ///
    /// # Errors
    ///
    /// The current directory cannot be read, or [`Self::from_dotenv_at`] failed.
    pub fn from_dotenv() -> Result<Self, ConfigError> {
        let start = std::env::current_dir()
            .map_err(|error| ConfigError::new(format!("current directory: {error}")))?;
        Self::from_dotenv_at(start, std::env::vars_os())
    }

    /// Read the nearest `.env` from `start` and apply `pairs` over it.
    ///
    /// `pairs` are the process variables. A missing file is success. A line
    /// whose first visible character is `#`, and an empty line, are skipped.
    /// An `export` prefix followed by whitespace is removed. The first `=`
    /// splits the key and the value. The key is trimmed. The value is not
    /// trimmed. One surrounding pair of `"` or `'` around the trimmed value
    /// is removed. A later line for the same key replaces the earlier one.
    /// A Unicode process pair replaces the file, including when the value is
    /// empty. Unknown keys are ignored.
    ///
    /// # Errors
    ///
    /// `start` is not a directory. The file cannot be read or is not UTF-8.
    /// A line has no `=` or the key is empty. A known process value is not
    /// Unicode. A known value fails the same checks as [`Self::from_env`].
    pub fn from_dotenv_at<P, I, K, V>(start: P, pairs: I) -> Result<Self, ConfigError>
    where
        P: AsRef<Path>,
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<OsStr>,
        V: AsRef<OsStr>,
    {
        let start = start.as_ref();
        if !start.is_dir() {
            return Err(ConfigError::new(format!(
                "{} is not a directory",
                start.display()
            )));
        }
        let mut values = HashMap::new();
        if let Some(path) = nearest_dotenv(start) {
            let text = read_dotenv(&path)?;
            values = parse_dotenv(&path, &text)?;
        }
        for (key, value) in pairs {
            let Some(key) = key.as_ref().to_str() else {
                continue;
            };
            let Some(value) = value.as_ref().to_str() else {
                if known_key(key) {
                    return Err(ConfigError::new(format!("{key} is not Unicode")));
                }
                continue;
            };
            values.insert(key.to_owned(), value.to_owned());
        }
        Self::from_lookup(|name| Ok(values.get(name).cloned()))
    }

    /// Client liveness from this process.
    ///
    /// `ping_frequency` is `JSON_RPC_PING_FREQUENCY_MS` when that variable is
    /// a positive number of milliseconds. A missing or empty variable stays
    /// `None`, and the ping loop does not start. `max_missed_pongs` is the
    /// stored limit.
    pub fn liveness(&self) -> ClientLivenessConfig {
        ClientLivenessConfig {
            ping_frequency: self.ping_frequency,
            max_missed_pongs: self.max_missed_pongs,
        }
    }

    /// Pause policy for [`ReconnectPolicy`]. `initial` and `budget` are the
    /// cooldown. `multiplier` is 1. `jitter_permille` is 0.
    pub fn reconnect_policy(&self) -> ReconnectPolicy {
        ReconnectPolicy {
            initial: self.reconnect_pause,
            multiplier: 1,
            jitter_permille: 0,
            budget: self.reconnect_pause,
        }
    }

    /// TCP profile for a client connect. The other fields stay at [`TcpProfile::default`].
    pub fn tcp_profile(&self) -> TcpProfile {
        TcpProfile {
            no_delay: self.tcp_no_delay,
            congestion: self.tcp_congestion,
            fast_open: self.tcp_fast_open,
            ..TcpProfile::default()
        }
    }

    /// Transport name used by the command line, such as `ws-http1`.
    pub fn transport_name(kind: TransportKind) -> &'static str {
        match kind {
            TransportKind::Http1 => "http1",
            TransportKind::Quic => "quic",
            TransportKind::Tcp => "tcp",
            TransportKind::Tls => "tls",
            TransportKind::WebSocketTcp => "ws-tcp",
            TransportKind::WebSocketHttp1 => "ws-http1",
            TransportKind::WebSocketTls => "ws-tls",
            TransportKind::WebSocketQuic => "ws-quic",
            TransportKind::WebSocketHttp3 => "ws-http3",
            TransportKind::Srt => "srt",
            TransportKind::WebSocketSrt => "ws-srt",
            TransportKind::Sctp => "sctp",
            TransportKind::WebSocketSctp => "ws-sctp",
            TransportKind::Mqtt => "mqtt",
            TransportKind::Amqp => "amqp",
            TransportKind::WebSocketMqtt => "ws-mqtt",
            TransportKind::WebSocketAmqp => "ws-amqp",
            TransportKind::Udp => "udp",
            TransportKind::Rtp => "rtp",
            TransportKind::Rudp => "rudp",
            TransportKind::WebSocketUdp => "ws-udp",
            TransportKind::WebSocketRtp => "ws-rtp",
            TransportKind::WebSocketRudp => "ws-rudp",
            TransportKind::Http3 => "http3",
            TransportKind::Coap => "coap",
            TransportKind::WebSocketCoap => "ws-coap",
        }
    }

    /// Parse one transport name. `None` is not a transport name.
    pub fn transport_by_name(name: &str) -> Option<TransportKind> {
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
            "ws-udp" => TransportKind::WebSocketUdp,
            "ws-rtp" => TransportKind::WebSocketRtp,
            "ws-rudp" => TransportKind::WebSocketRudp,
            "http3" => TransportKind::Http3,
            "coap" => TransportKind::Coap,
            "ws-coap" => TransportKind::WebSocketCoap,
            _ => return None,
        })
    }

    fn from_lookup<F>(mut lookup: F) -> Result<Self, ConfigError>
    where
        F: FnMut(&str) -> Result<Option<String>, ConfigError>,
    {
        let mut config = Self::default();
        if let Some(text) = present(&mut lookup, "JSON_RPC_DIALECT")? {
            config.dialect = Self::parse_dialect(&text)?;
        }
        if let Some(text) = present(&mut lookup, "JSON_RPC_REQUEST_TIMEOUT_MS")? {
            let millis = positive_u64("JSON_RPC_REQUEST_TIMEOUT_MS", &text)?;
            config.request_timeout = Duration::from_millis(millis);
        }
        if let Some(text) = present(&mut lookup, "JSON_RPC_OUTBOUND_QUEUE")? {
            config.limits.outbound_queue_capacity =
                positive_usize("JSON_RPC_OUTBOUND_QUEUE", &text)?;
        }
        if let Some(text) = present(&mut lookup, "JSON_RPC_MAX_IN_FLIGHT")? {
            config.limits.max_in_flight_requests = positive_usize("JSON_RPC_MAX_IN_FLIGHT", &text)?;
        }
        if let Some(text) = present(&mut lookup, "JSON_RPC_STREAM_BUFFER")? {
            config.limits.stream_buffer = positive_usize("JSON_RPC_STREAM_BUFFER", &text)?;
        }
        if let Some(text) = present(&mut lookup, "JSON_RPC_TRANSPORT")? {
            config.transports = parse_transports(&text)?;
        }
        if let Some(text) = present(&mut lookup, "JSON_RPC_BIND")? {
            config.bind = parse_bind(&text)?;
        }
        if let Some(text) = present(&mut lookup, "JSON_RPC_HOST")? {
            config.hosts = parse_hosts(&text)?;
        }
        if let Some(text) = present(&mut lookup, "JSON_RPC_CERT")? {
            config.cert_path = Some(PathBuf::from(text));
        }
        if let Some(text) = present(&mut lookup, "JSON_RPC_KEY")? {
            config.key_path = Some(PathBuf::from(text));
        }
        if let Some(text) = present(&mut lookup, "JSON_RPC_CA")? {
            config.ca_path = Some(PathBuf::from(text));
        }
        if let Some(text) = present(&mut lookup, "JSON_RPC_SERVER_NAME")? {
            config.server_name = Some(text);
        }
        if let Some(text) = present(&mut lookup, "JSON_RPC_MAX_MISSED_PONGS")? {
            let value = positive_u64("JSON_RPC_MAX_MISSED_PONGS", &text)?;
            config.max_missed_pongs = u32::try_from(value)
                .map_err(|_| ConfigError::new("JSON_RPC_MAX_MISSED_PONGS does not fit in u32"))?;
        }
        if let Some(text) = present(&mut lookup, "JSON_RPC_PING_FREQUENCY_MS")? {
            let millis = positive_u64("JSON_RPC_PING_FREQUENCY_MS", &text)?;
            config.ping_frequency = Some(Duration::from_millis(millis));
        }
        if let Some(text) = present(&mut lookup, "JSON_RPC_RECONNECT_COOLDOWN_MS")? {
            let millis = nonnegative_u64("JSON_RPC_RECONNECT_COOLDOWN_MS", &text)?;
            config.reconnect_pause = Duration::from_millis(millis);
        }
        if let Some(text) = present(&mut lookup, "JSON_RPC_TCP_NODELAY")? {
            config.tcp_no_delay = parse_bool("JSON_RPC_TCP_NODELAY", &text)?;
        }
        if let Some(text) = present(&mut lookup, "JSON_RPC_TCP_CONGESTION")? {
            config.tcp_congestion = parse_congestion(&text)?;
        }
        if let Some(text) = present(&mut lookup, "JSON_RPC_TCP_FASTOPEN")? {
            config.tcp_fast_open = parse_bool("JSON_RPC_TCP_FASTOPEN", &text)?;
        }
        if let Some(text) = present(&mut lookup, "JSON_RPC_UDP_RETRANSMIT_MS")? {
            let millis = positive_u64("JSON_RPC_UDP_RETRANSMIT_MS", &text)?;
            config.udp_retransmit = Duration::from_millis(millis);
        }
        if let Some(text) = present(&mut lookup, "JSON_RPC_UDP_MAX_RETRANSMITS")? {
            config.udp_max_retransmits = nonnegative_u32("JSON_RPC_UDP_MAX_RETRANSMITS", &text)?;
        }
        if let Some(text) = present(&mut lookup, "JSON_RPC_MQTT_OPERATION_TIMEOUT_MS")? {
            let millis = positive_u64("JSON_RPC_MQTT_OPERATION_TIMEOUT_MS", &text)?;
            config.mqtt_operation_timeout = Duration::from_millis(millis);
        }
        if let Some(text) = present(&mut lookup, "JSON_RPC_AMQP_OPERATION_TIMEOUT_MS")? {
            let millis = positive_u64("JSON_RPC_AMQP_OPERATION_TIMEOUT_MS", &text)?;
            config.amqp_operation_timeout = Duration::from_millis(millis);
        }
        Ok(config)
    }

    /// Read the dialect field.
    ///
    /// Empty text and the word `stay_v2` are [`DialectPreference::StayV2`].
    /// The same JSON object that `negotiate` accepts yields the same variant.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] when the text is unknown, a dialect or feature name is
    /// unknown, `offer` lists no dialects, or the JSON is broken. That error
    /// does not become [`DialectPreference::StayV2`].
    ///
    /// # Examples
    ///
    /// ```
    /// use json_rpc_config::ProcessConfig;
    /// let dialect = ProcessConfig::parse_dialect("")?;
    /// # let _ = dialect;
    /// # Ok::<(), json_rpc_config::ConfigError>(())
    /// ```
    pub fn parse_dialect(text: &str) -> Result<DialectPreference, ConfigError> {
        let text = text.trim();
        if text.is_empty() || text == "stay_v2" {
            return Ok(DialectPreference::StayV2);
        }
        parse_preference(text).map_err(ConfigError::new)
    }
}

fn present<F>(lookup: &mut F, name: &str) -> Result<Option<String>, ConfigError>
where
    F: FnMut(&str) -> Result<Option<String>, ConfigError>,
{
    let Some(value) = lookup(name)? else {
        return Ok(None);
    };
    let trimmed = value.trim();
    if trimmed.is_empty() {
        Ok(None)
    } else {
        Ok(Some(trimmed.to_owned()))
    }
}

fn positive_u64(name: &str, text: &str) -> Result<u64, ConfigError> {
    let value = positive_u128(name, text)?;
    u64::try_from(value).map_err(|_| ConfigError::new(format!("{name} does not fit in u64")))
}

fn positive_usize(name: &str, text: &str) -> Result<usize, ConfigError> {
    let value = positive_u128(name, text)?;
    usize::try_from(value).map_err(|_| ConfigError::new(format!("{name} does not fit in usize")))
}

fn positive_u128(name: &str, text: &str) -> Result<u128, ConfigError> {
    if text.is_empty() || text.bytes().any(|byte| !byte.is_ascii_digit()) {
        return Err(ConfigError::new(format!(
            "{name} is not a positive integer"
        )));
    }
    let value = text
        .parse::<u128>()
        .map_err(|_| ConfigError::new(format!("{name} does not fit")))?;
    if value == 0 {
        return Err(ConfigError::new(format!(
            "{name} is not a positive integer"
        )));
    }
    Ok(value)
}

fn nonnegative_u64(name: &str, text: &str) -> Result<u64, ConfigError> {
    if text.is_empty() || text.bytes().any(|byte| !byte.is_ascii_digit()) {
        return Err(ConfigError::new(format!("{name} is not an integer")));
    }
    let value = text
        .parse::<u128>()
        .map_err(|_| ConfigError::new(format!("{name} is not an integer")))?;
    u64::try_from(value).map_err(|_| ConfigError::new(format!("{name} is not an integer")))
}

fn nonnegative_u32(name: &str, text: &str) -> Result<u32, ConfigError> {
    let value = nonnegative_u64(name, text)?;
    u32::try_from(value).map_err(|_| ConfigError::new(format!("{name} is not an integer")))
}

fn parse_bool(name: &str, text: &str) -> Result<bool, ConfigError> {
    match text.to_ascii_lowercase().as_str() {
        "true" | "yes" | "1" => Ok(true),
        "false" | "no" | "0" => Ok(false),
        _ => Err(ConfigError::new(format!("{name} is not a boolean"))),
    }
}

fn parse_congestion(text: &str) -> Result<TcpCongestion, ConfigError> {
    match text.to_ascii_lowercase().as_str() {
        "cubic" => Ok(TcpCongestion::Cubic),
        "system" => Ok(TcpCongestion::System),
        _ => Err(ConfigError::new(
            "JSON_RPC_TCP_CONGESTION is not cubic or system",
        )),
    }
}

fn parse_transports(text: &str) -> Result<Vec<TransportKind>, ConfigError> {
    let mut kinds = Vec::new();
    for piece in text.split(',') {
        let name = piece.trim();
        let Some(kind) = ProcessConfig::transport_by_name(name) else {
            return Err(ConfigError::new(
                "JSON_RPC_TRANSPORT is not a transport name",
            ));
        };
        kinds.push(kind);
    }
    if kinds.is_empty() {
        return Err(ConfigError::new(
            "JSON_RPC_TRANSPORT is not a transport name",
        ));
    }
    Ok(kinds)
}

fn parse_bind(text: &str) -> Result<Vec<IpAddr>, ConfigError> {
    let mut addresses = Vec::new();
    for piece in text.split(',') {
        let name = piece.trim();
        let Ok(address) = name.parse::<IpAddr>() else {
            return Err(ConfigError::new("JSON_RPC_BIND is not an IP address"));
        };
        addresses.push(address);
    }
    if addresses.is_empty() {
        return Err(ConfigError::new("JSON_RPC_BIND is not an IP address"));
    }
    Ok(addresses)
}

fn parse_hosts(text: &str) -> Result<Vec<String>, ConfigError> {
    let mut hosts = Vec::new();
    for piece in text.split(',') {
        let name = piece.trim();
        if name.is_empty() {
            return Err(ConfigError::new("JSON_RPC_HOST is not a host name"));
        }
        hosts.push(name.to_owned());
    }
    if hosts.is_empty() {
        return Err(ConfigError::new("JSON_RPC_HOST is not a host name"));
    }
    Ok(hosts)
}

fn known_key(name: &str) -> bool {
    matches!(
        name,
        "JSON_RPC_DIALECT"
            | "JSON_RPC_REQUEST_TIMEOUT_MS"
            | "JSON_RPC_OUTBOUND_QUEUE"
            | "JSON_RPC_MAX_IN_FLIGHT"
            | "JSON_RPC_STREAM_BUFFER"
            | "JSON_RPC_TRANSPORT"
            | "JSON_RPC_BIND"
            | "JSON_RPC_HOST"
            | "JSON_RPC_CERT"
            | "JSON_RPC_KEY"
            | "JSON_RPC_CA"
            | "JSON_RPC_SERVER_NAME"
            | "JSON_RPC_MAX_MISSED_PONGS"
            | "JSON_RPC_PING_FREQUENCY_MS"
            | "JSON_RPC_RECONNECT_COOLDOWN_MS"
            | "JSON_RPC_TCP_NODELAY"
            | "JSON_RPC_TCP_CONGESTION"
            | "JSON_RPC_TCP_FASTOPEN"
            | "JSON_RPC_UDP_RETRANSMIT_MS"
            | "JSON_RPC_UDP_MAX_RETRANSMITS"
            | "JSON_RPC_MQTT_OPERATION_TIMEOUT_MS"
            | "JSON_RPC_AMQP_OPERATION_TIMEOUT_MS"
    )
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

fn read_dotenv(path: &Path) -> Result<String, ConfigError> {
    let bytes = std::fs::read(path)
        .map_err(|error| ConfigError::new(format!("failed to read {}: {error}", path.display())))?;
    String::from_utf8(bytes)
        .map_err(|_| ConfigError::new(format!("{} is not UTF-8", path.display())))
}

fn parse_dotenv(path: &Path, text: &str) -> Result<HashMap<String, String>, ConfigError> {
    let mut values = HashMap::new();
    for line in text.split('\n') {
        let line = line.strip_suffix('\r').unwrap_or(line);
        let visible = line.trim_start();
        if visible.is_empty() || visible.starts_with('#') {
            continue;
        }
        let body = strip_export(visible);
        let Some((key, value)) = body.split_once('=') else {
            return Err(ConfigError::new(format!("{} has no '='", path.display())));
        };
        let key = key.trim();
        if key.is_empty() {
            return Err(ConfigError::new(format!(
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

fn parse_preference(text: &str) -> Result<DialectPreference, String> {
    let mut scan = Scan { text, index: 0 };
    let value = scan.value()?;
    scan.skip();
    if scan.index != scan.text.len() {
        return Err("trailing data after the preference".to_owned());
    }
    let Node::Object(fields) = value else {
        return Err("preference must be a JSON object".to_owned());
    };
    let kind = field(&fields, "kind").ok_or_else(|| "preference needs a kind".to_owned())?;
    let Node::String(kind) = kind else {
        return Err("preference kind must be a string".to_owned());
    };
    match kind.as_str() {
        "stay_v2" => Ok(DialectPreference::StayV2),
        "offer" => parse_offer(&fields),
        other => Err(format!("unknown preference kind {other}")),
    }
}

fn parse_offer(fields: &[(String, Node)]) -> Result<DialectPreference, String> {
    let dialects = field(fields, "dialects").ok_or_else(|| "offer needs dialects".to_owned())?;
    let Node::Array(dialects) = dialects else {
        return Err("dialects must be an array".to_owned());
    };
    if dialects.is_empty() {
        return Err("offer dialects are empty".to_owned());
    }
    let mut set = DialectSet::empty();
    for item in dialects {
        let Node::String(name) = item else {
            return Err("dialect name must be a string".to_owned());
        };
        let Some(dialect) = Dialect::from_wire(name) else {
            return Err(format!("unknown dialect {name}"));
        };
        set.insert(dialect);
    }
    let mut features = FeatureSet::default();
    if let Some(list) = field(fields, "features") {
        let Node::Array(list) = list else {
            return Err("features must be an array".to_owned());
        };
        for item in list {
            let Node::String(name) = item else {
                return Err("feature name must be a string".to_owned());
            };
            let Some(feature) = Feature::from_wire(name) else {
                return Err(format!("unknown feature {name}"));
            };
            features.insert(feature);
        }
    }
    Ok(DialectPreference::Offer {
        dialects: set,
        features,
    })
}

fn field<'a>(fields: &'a [(String, Node)], name: &str) -> Option<&'a Node> {
    fields
        .iter()
        .rev()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value)
}

enum Node {
    String(String),
    Array(Vec<Node>),
    Object(Vec<(String, Node)>),
    Other,
}

struct Scan<'a> {
    text: &'a str,
    index: usize,
}

impl<'a> Scan<'a> {
    fn skip(&mut self) {
        while let Some(byte) = self.text.as_bytes().get(self.index).copied() {
            if byte.is_ascii_whitespace() {
                self.index += 1;
            } else {
                break;
            }
        }
    }

    fn value(&mut self) -> Result<Node, String> {
        self.skip();
        match self.text.as_bytes().get(self.index).copied() {
            Some(b'{') => self.object(),
            Some(b'[') => self.array(),
            Some(b'"') => Ok(Node::String(self.string()?)),
            Some(b't') => self.word("true").map(|()| Node::Other),
            Some(b'f') => self.word("false").map(|()| Node::Other),
            Some(b'n') => self.word("null").map(|()| Node::Other),
            Some(b'-') | Some(b'0'..=b'9') => self.number().map(|()| Node::Other),
            _ => Err("broken JSON".to_owned()),
        }
    }

    fn object(&mut self) -> Result<Node, String> {
        self.bump(b'{')?;
        let mut fields = Vec::new();
        self.skip();
        if self.eat(b'}') {
            return Ok(Node::Object(fields));
        }
        loop {
            self.skip();
            let key = self.string()?;
            self.skip();
            self.bump(b':')?;
            let value = self.value()?;
            fields.push((key, value));
            self.skip();
            if self.eat(b'}') {
                return Ok(Node::Object(fields));
            }
            self.bump(b',')?;
        }
    }

    fn array(&mut self) -> Result<Node, String> {
        self.bump(b'[')?;
        let mut items = Vec::new();
        self.skip();
        if self.eat(b']') {
            return Ok(Node::Array(items));
        }
        loop {
            items.push(self.value()?);
            self.skip();
            if self.eat(b']') {
                return Ok(Node::Array(items));
            }
            self.bump(b',')?;
        }
    }

    fn string(&mut self) -> Result<String, String> {
        self.bump(b'"')?;
        let mut text = String::new();
        let bytes = self.text.as_bytes();
        while let Some(byte) = bytes.get(self.index).copied() {
            self.index += 1;
            match byte {
                b'"' => return Ok(text),
                b'\\' => {
                    let escape = bytes.get(self.index).copied().ok_or("broken JSON")?;
                    self.index += 1;
                    text.push(escaped(escape)?);
                }
                byte if byte < 0x20 => return Err("broken JSON".to_owned()),
                byte => text.push(char::from(byte)),
            }
        }
        Err("broken JSON".to_owned())
    }

    fn number(&mut self) -> Result<(), String> {
        let start = self.index;
        if self.eat(b'-') {
            // A leading sign still needs a digit.
        }
        let bytes = self.text.as_bytes();
        if bytes.get(self.index).copied() == Some(b'0') {
            self.index += 1;
        } else if matches!(bytes.get(self.index).copied(), Some(b'1'..=b'9')) {
            while matches!(bytes.get(self.index).copied(), Some(b'0'..=b'9')) {
                self.index += 1;
            }
        } else {
            return Err("broken JSON".to_owned());
        }
        if self.eat(b'.') {
            if !matches!(bytes.get(self.index).copied(), Some(b'0'..=b'9')) {
                return Err("broken JSON".to_owned());
            }
            while matches!(bytes.get(self.index).copied(), Some(b'0'..=b'9')) {
                self.index += 1;
            }
        }
        if matches!(bytes.get(self.index).copied(), Some(b'e' | b'E')) {
            self.index += 1;
            if matches!(bytes.get(self.index).copied(), Some(b'+' | b'-')) {
                self.index += 1;
            }
            if !matches!(bytes.get(self.index).copied(), Some(b'0'..=b'9')) {
                return Err("broken JSON".to_owned());
            }
            while matches!(bytes.get(self.index).copied(), Some(b'0'..=b'9')) {
                self.index += 1;
            }
        }
        if self.index == start {
            return Err("broken JSON".to_owned());
        }
        Ok(())
    }

    fn word(&mut self, word: &str) -> Result<(), String> {
        let end = self.index + word.len();
        if self.text.get(self.index..end) == Some(word) {
            self.index = end;
            return Ok(());
        }
        Err("broken JSON".to_owned())
    }

    fn bump(&mut self, expected: u8) -> Result<(), String> {
        if self.eat(expected) {
            Ok(())
        } else {
            Err("broken JSON".to_owned())
        }
    }

    fn eat(&mut self, expected: u8) -> bool {
        if self.text.as_bytes().get(self.index).copied() == Some(expected) {
            self.index += 1;
            true
        } else {
            false
        }
    }
}

fn escaped(byte: u8) -> Result<char, String> {
    Ok(match byte {
        b'"' => '"',
        b'\\' => '\\',
        b'/' => '/',
        b'b' => '\u{0008}',
        b'f' => '\u{000c}',
        b'n' => '\n',
        b'r' => '\r',
        b't' => '\t',
        _ => return Err("broken JSON".to_owned()),
    })
}

#[cfg(test)]
mod tests {
    use std::net::IpAddr;
    use std::path::Path;
    use std::time::Duration;

    use json_rpc::{
        ClientLimits, Dialect, DialectPreference, DialectSet, Feature, FeatureSet, TcpCongestion,
        TransportKind,
    };

    use super::*;

    fn offer() -> DialectPreference {
        let mut dialects = DialectSet::empty();
        dialects.insert(Dialect::from_wire("2.0").expect("2.0"));
        dialects.insert(Dialect::from_wire("4.0").expect("4.0"));
        let mut features = FeatureSet::default();
        features.insert(Feature::from_wire("stream").expect("stream"));
        DialectPreference::Offer { dialects, features }
    }

    #[test]
    fn dialect_field() {
        assert_eq!(ProcessConfig::default().dialect, default_dialect());
        assert_eq!(
            ProcessConfig::parse_dialect("").expect("empty"),
            DialectPreference::StayV2
        );
        assert_eq!(
            ProcessConfig::parse_dialect("stay_v2").expect("word"),
            DialectPreference::StayV2
        );
        assert_eq!(
            ProcessConfig::parse_dialect(r#"{"kind":"stay_v2"}"#).expect("json stay"),
            DialectPreference::StayV2
        );
        assert_eq!(
            ProcessConfig::parse_dialect(
                r#"{"kind":"offer","dialects":["2.0","4.0"],"features":["stream"]}"#
            )
            .expect("offer"),
            offer()
        );
        assert!(ProcessConfig::parse_dialect("9.0").is_err());
        assert!(ProcessConfig::parse_dialect("{").is_err());
        assert!(
            ProcessConfig::parse_dialect(r#"{"kind":"offer","dialects":["9.0"],"features":[]}"#)
                .is_err()
        );
    }

    #[test]
    fn defaults_match_the_client_and_an_empty_environment_keeps_them() {
        let config = ProcessConfig::default();
        assert_eq!(config.dialect, default_dialect());
        assert_eq!(config.request_timeout, Duration::from_secs(30));
        assert_eq!(config.limits.outbound_queue_capacity, 64);
        assert_eq!(config.limits.max_in_flight_requests, 256);
        assert_eq!(config.limits.stream_buffer, 32);
        assert_eq!(config.limits, ClientLimits::default());
        assert_eq!(load(&[]).expect("missing"), config);
        assert_eq!(
            load(&[
                ("JSON_RPC_DIALECT", "  "),
                ("JSON_RPC_REQUEST_TIMEOUT_MS", ""),
                ("JSON_RPC_OUTBOUND_QUEUE", " "),
                ("JSON_RPC_MAX_IN_FLIGHT", "\t"),
                ("JSON_RPC_STREAM_BUFFER", "  "),
            ])
            .expect("blank"),
            config
        );
        let names = [
            "JSON_RPC_DIALECT",
            "JSON_RPC_REQUEST_TIMEOUT_MS",
            "JSON_RPC_OUTBOUND_QUEUE",
            "JSON_RPC_MAX_IN_FLIGHT",
            "JSON_RPC_STREAM_BUFFER",
        ];
        if names.iter().all(|name| std::env::var_os(name).is_none()) {
            assert_eq!(ProcessConfig::from_env().expect("process"), config);
        }
    }

    #[test]
    fn environment_overrides_each_field() {
        let config = load(&[
            (
                "JSON_RPC_DIALECT",
                r#"{"kind":"offer","dialects":["2.0","4.0"],"features":["stream"]}"#,
            ),
            ("JSON_RPC_REQUEST_TIMEOUT_MS", " 1500 "),
            ("JSON_RPC_OUTBOUND_QUEUE", "8"),
            ("JSON_RPC_MAX_IN_FLIGHT", "4"),
            ("JSON_RPC_STREAM_BUFFER", "2"),
        ])
        .expect("values");
        assert_eq!(config.dialect, offer());
        assert_eq!(config.request_timeout, Duration::from_millis(1500));
        assert_eq!(config.limits.outbound_queue_capacity, 8);
        assert_eq!(config.limits.max_in_flight_requests, 4);
        assert_eq!(config.limits.stream_buffer, 2);
    }

    #[test]
    fn bad_numbers_and_dialects_stay_errors() {
        for (name, text) in [
            ("JSON_RPC_REQUEST_TIMEOUT_MS", "0"),
            ("JSON_RPC_REQUEST_TIMEOUT_MS", "00"),
            ("JSON_RPC_REQUEST_TIMEOUT_MS", "+1"),
            ("JSON_RPC_REQUEST_TIMEOUT_MS", "-1"),
            ("JSON_RPC_REQUEST_TIMEOUT_MS", "1.5"),
            ("JSON_RPC_REQUEST_TIMEOUT_MS", "1.0"),
            ("JSON_RPC_REQUEST_TIMEOUT_MS", "6 4"),
            ("JSON_RPC_REQUEST_TIMEOUT_MS", "abc"),
            ("JSON_RPC_REQUEST_TIMEOUT_MS", "1e2"),
            ("JSON_RPC_REQUEST_TIMEOUT_MS", "18446744073709551616"),
            ("JSON_RPC_OUTBOUND_QUEUE", "0"),
            ("JSON_RPC_OUTBOUND_QUEUE", "+8"),
            ("JSON_RPC_OUTBOUND_QUEUE", "1.0"),
            ("JSON_RPC_MAX_IN_FLIGHT", "-4"),
            ("JSON_RPC_MAX_IN_FLIGHT", "nope"),
            ("JSON_RPC_STREAM_BUFFER", "0"),
            ("JSON_RPC_STREAM_BUFFER", "2 2"),
            ("JSON_RPC_STREAM_BUFFER", "18446744073709551616"),
            ("JSON_RPC_DIALECT", "9.0"),
            ("JSON_RPC_DIALECT", "{"),
        ] {
            assert!(load(&[(name, text)]).is_err(), "{name}={text}");
        }
    }

    fn load(values: &[(&str, &str)]) -> Result<ProcessConfig, ConfigError> {
        ProcessConfig::from_lookup(|name| {
            Ok(values
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| (*value).to_owned()))
        })
    }

    #[test]
    fn command_fields_keep_defaults_until_a_value_is_present() {
        let config = ProcessConfig::default();
        assert_eq!(
            config.transports,
            vec![TransportKind::Tcp, TransportKind::Http1]
        );
        assert_eq!(config.bind, vec![IpAddr::from([127, 0, 0, 1])]);
        assert_eq!(config.hosts, vec!["localhost".to_owned()]);
        assert_eq!(config.cert_path, None);
        assert_eq!(config.max_missed_pongs, 3);
        assert_eq!(config.reconnect_pause, Duration::ZERO);
        assert!(config.tcp_no_delay);
        assert_eq!(config.tcp_congestion, TcpCongestion::Cubic);
        assert!(config.tcp_fast_open);
        assert_eq!(config.udp_retransmit, Duration::from_millis(50));
        assert_eq!(config.udp_max_retransmits, 5);
        assert_eq!(config.mqtt_operation_timeout, Duration::from_secs(10));
        assert_eq!(config.amqp_operation_timeout, Duration::from_secs(10));
        assert_eq!(config.liveness().ping_frequency, None);
        assert_eq!(config.liveness().max_missed_pongs, 3);
        let policy = config.reconnect_policy();
        assert_eq!(policy.initial, Duration::ZERO);
        assert_eq!(policy.budget, Duration::ZERO);
        assert_eq!(policy.multiplier, 1);
        assert_eq!(policy.jitter_permille, 0);
        let profile = config.tcp_profile();
        assert_eq!(profile.fast_open_queue_len, 1024);
        assert_eq!(profile.congestion, TcpCongestion::Cubic);
        assert_eq!(
            load(&[
                ("JSON_RPC_TRANSPORT", " "),
                ("JSON_RPC_BIND", ""),
                ("JSON_RPC_HOST", " "),
                ("JSON_RPC_CERT", ""),
                ("JSON_RPC_MAX_MISSED_PONGS", " "),
                ("JSON_RPC_PING_FREQUENCY_MS", ""),
                ("JSON_RPC_RECONNECT_COOLDOWN_MS", ""),
                ("JSON_RPC_TCP_NODELAY", " "),
                ("JSON_RPC_TCP_CONGESTION", ""),
                ("JSON_RPC_TCP_FASTOPEN", " "),
                ("JSON_RPC_UDP_RETRANSMIT_MS", ""),
                ("JSON_RPC_UDP_MAX_RETRANSMITS", " "),
                ("JSON_RPC_MQTT_OPERATION_TIMEOUT_MS", ""),
                ("JSON_RPC_AMQP_OPERATION_TIMEOUT_MS", " "),
            ])
            .expect("blank"),
            config
        );
    }

    #[test]
    fn command_fields_parse_and_reject_bad_text() {
        let config = load(&[
            ("JSON_RPC_TRANSPORT", " ws-http1, udp "),
            ("JSON_RPC_BIND", " 127.0.0.1, ::1 "),
            ("JSON_RPC_HOST", " rpc.example, localhost "),
            ("JSON_RPC_CERT", " /tmp/cert.pem "),
            ("JSON_RPC_KEY", "key.pem"),
            ("JSON_RPC_CA", "ca.pem"),
            ("JSON_RPC_SERVER_NAME", "rpc.example"),
            ("JSON_RPC_MAX_MISSED_PONGS", "4"),
            ("JSON_RPC_RECONNECT_COOLDOWN_MS", "0"),
            ("JSON_RPC_TCP_NODELAY", "YES"),
            ("JSON_RPC_TCP_CONGESTION", "System"),
            ("JSON_RPC_TCP_FASTOPEN", "0"),
            ("JSON_RPC_UDP_RETRANSMIT_MS", "80"),
            ("JSON_RPC_UDP_MAX_RETRANSMITS", "0"),
            ("JSON_RPC_MQTT_OPERATION_TIMEOUT_MS", "2500"),
            ("JSON_RPC_AMQP_OPERATION_TIMEOUT_MS", "1500"),
        ])
        .expect("values");
        assert_eq!(
            config.transports,
            vec![TransportKind::WebSocketHttp1, TransportKind::Udp]
        );
        assert_eq!(
            config.bind,
            vec![
                "127.0.0.1".parse::<IpAddr>().expect("v4"),
                "::1".parse::<IpAddr>().expect("v6"),
            ]
        );
        assert_eq!(
            config.hosts,
            vec!["rpc.example".to_owned(), "localhost".to_owned()]
        );
        assert_eq!(
            config.cert_path.as_deref(),
            Some(Path::new("/tmp/cert.pem"))
        );
        assert_eq!(config.server_name.as_deref(), Some("rpc.example"));
        assert_eq!(config.max_missed_pongs, 4);
        assert_eq!(config.reconnect_pause, Duration::ZERO);
        assert!(config.tcp_no_delay);
        assert_eq!(config.tcp_congestion, TcpCongestion::System);
        assert!(!config.tcp_fast_open);
        assert_eq!(config.udp_retransmit, Duration::from_millis(80));
        assert_eq!(config.udp_max_retransmits, 0);
        assert_eq!(config.mqtt_operation_timeout, Duration::from_millis(2500));
        assert_eq!(config.amqp_operation_timeout, Duration::from_millis(1500));
        let policy = config.reconnect_policy();
        assert_eq!(policy.initial, Duration::ZERO);
        assert_eq!(policy.multiplier, 1);

        let missed = load(&[("JSON_RPC_MAX_MISSED_PONGS", "0")]).expect_err("zero");
        assert_eq!(
            missed.to_string(),
            "JSON_RPC_MAX_MISSED_PONGS is not a positive integer"
        );
        for (name, text) in [
            ("JSON_RPC_TRANSPORT", "bbr"),
            ("JSON_RPC_BIND", "not-an-ip"),
            ("JSON_RPC_HOST", "ok,,name"),
            ("JSON_RPC_TCP_NODELAY", "maybe"),
            ("JSON_RPC_TCP_CONGESTION", "bbr"),
            ("JSON_RPC_RECONNECT_COOLDOWN_MS", "-1"),
            ("JSON_RPC_RECONNECT_COOLDOWN_MS", "1.5"),
            ("JSON_RPC_UDP_MAX_RETRANSMITS", "nope"),
            ("JSON_RPC_UDP_RETRANSMIT_MS", "0"),
            ("JSON_RPC_MQTT_OPERATION_TIMEOUT_MS", "0"),
            ("JSON_RPC_AMQP_OPERATION_TIMEOUT_MS", "+1"),
        ] {
            let error = load(&[(name, text)]).expect_err(name);
            assert!(error.to_string().contains(name), "{error}");
        }
        assert_eq!(
            load(&[("JSON_RPC_TCP_CONGESTION", "bbr")])
                .expect_err("bbr")
                .to_string(),
            "JSON_RPC_TCP_CONGESTION is not cubic or system"
        );
        assert_eq!(
            load(&[("JSON_RPC_RECONNECT_COOLDOWN_MS", "abc")])
                .expect_err("cooldown")
                .to_string(),
            "JSON_RPC_RECONNECT_COOLDOWN_MS is not an integer"
        );
    }

    #[test]
    fn missing_dotenv_matches_the_process_and_the_process_wins() {
        let dir =
            std::env::temp_dir().join(format!("json-rpc-config-missing-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir(&dir).expect("temp");
        let pairs = [("JSON_RPC_OUTBOUND_QUEUE", "12")];
        let from_file = ProcessConfig::from_dotenv_at(&dir, pairs).expect("missing file");
        let from_process = load(&pairs).expect("process");
        assert_eq!(from_file, from_process);
        assert_eq!(from_file.limits.outbound_queue_capacity, 12);

        let file = dir.join(".env");
        std::fs::write(
            &file,
            "\n# comment\nexport JSON_RPC_OUTBOUND_QUEUE=\"9\"\nJSON_RPC_STREAM_BUFFER=3\nJSON_RPC_HOST='rpc.example'\nIGNORED=1\n",
        )
        .expect("write");
        let merged =
            ProcessConfig::from_dotenv_at(&dir, [("JSON_RPC_OUTBOUND_QUEUE", "4")]).expect("merge");
        assert_eq!(merged.limits.outbound_queue_capacity, 4);
        assert_eq!(merged.limits.stream_buffer, 3);
        assert_eq!(merged.hosts, vec!["rpc.example".to_owned()]);
        let cleared = ProcessConfig::from_dotenv_at(&dir, [("JSON_RPC_STREAM_BUFFER", "")])
            .expect("empty process");
        assert_eq!(cleared.limits.outbound_queue_capacity, 9);
        assert_eq!(cleared.limits.stream_buffer, 32);

        let missing = dir.join("absent");
        let error = ProcessConfig::from_dotenv_at(&missing, std::iter::empty::<(&str, &str)>())
            .expect_err("directory");
        assert!(error.to_string().contains("is not a directory"));
        std::fs::write(&file, b"\xff").expect("bytes");
        assert!(ProcessConfig::from_dotenv_at(&dir, std::iter::empty::<(&str, &str)>()).is_err());
        std::fs::write(&file, "NOEQUALS\n").expect("line");
        assert!(ProcessConfig::from_dotenv_at(&dir, std::iter::empty::<(&str, &str)>()).is_err());
        std::fs::write(&file, " =value\n").expect("key");
        assert!(ProcessConfig::from_dotenv_at(&dir, std::iter::empty::<(&str, &str)>()).is_err());
        let _ = std::fs::remove_dir_all(&dir);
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

    fn catalog_kinds() -> [TransportKind; 26] {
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
            TransportKind::WebSocketUdp,
            TransportKind::WebSocketRtp,
            TransportKind::WebSocketRudp,
        ]
    }

    #[test]
    fn transport_names_follow_the_catalog_once() {
        let names = catalog_names();
        let kinds = catalog_kinds();
        assert_eq!(names.len(), kinds.len());
        let mut seen = Vec::new();
        for (name, kind) in names.iter().zip(kinds) {
            let parsed = ProcessConfig::transport_by_name(name)
                .unwrap_or_else(|| panic!("missing {name}"));
            // The pair is the variant, so two names with one flow still fail when swapped.
            assert_eq!(parsed, kind, "{name}");
            assert_eq!(ProcessConfig::transport_name(kind), *name, "{name}");
            assert!(!seen.contains(&kind), "duplicate {name}");
            seen.push(kind);
        }
        assert_eq!(seen.len(), kinds.len());
        assert!(ProcessConfig::transport_by_name("").is_none());
        assert!(ProcessConfig::transport_by_name("not-a-transport").is_none());
    }

    struct PingCarrier {
        pings: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        documents: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        ping: bool,
    }

    impl PingCarrier {
        fn new(ping: bool) -> Self {
            Self {
                pings: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                documents: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                ping,
            }
        }
    }

    impl json_rpc::RpcClientTransport for PingCarrier {
        fn send<'a>(
            &'a self,
            _message: bytes::Bytes,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = Result<Option<bytes::Bytes>, json_rpc::TransportError>,
                    > + Send
                    + 'a,
            >,
        > {
            let documents = std::sync::Arc::clone(&self.documents);
            Box::pin(async move {
                documents.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Ok(None)
            })
        }

        fn supports_transport_ping(&self) -> bool {
            self.ping
        }

        fn transport_ping<'a>(
            &'a self,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<Output = Result<(), json_rpc::TransportError>> + Send + 'a,
            >,
        > {
            let pings = std::sync::Arc::clone(&self.pings);
            Box::pin(async move {
                pings.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Ok(())
            })
        }
    }

    fn client_from(process: &ProcessConfig) -> json_rpc::RpcClientConfig {
        json_rpc::RpcClientConfig {
            liveness: process.liveness(),
            ..json_rpc::RpcClientConfig::default()
        }
    }

    #[tokio::test]
    async fn ping_frequency_reaches_the_client_only_from_the_caller() {
        let missing = load(&[]).expect("missing");
        assert_eq!(missing.liveness().ping_frequency, None);
        assert_eq!(missing.liveness().max_missed_pongs, 3);

        let second = load(&[("JSON_RPC_PING_FREQUENCY_MS", "1000")]).expect("1000");
        assert_eq!(
            second.liveness().ping_frequency,
            Some(Duration::from_secs(1))
        );
        assert_eq!(second.liveness().max_missed_pongs, 3);

        let empty = load(&[("JSON_RPC_PING_FREQUENCY_MS", "")]).expect("empty");
        assert_eq!(empty.liveness().ping_frequency, None);

        let zero = load(&[("JSON_RPC_PING_FREQUENCY_MS", "0")]).expect_err("zero");
        assert_eq!(
            zero.to_string(),
            "JSON_RPC_PING_FREQUENCY_MS is not a positive integer"
        );

        let period = Duration::from_millis(40);
        let frequent = load(&[("JSON_RPC_PING_FREQUENCY_MS", "40")]).expect("40");
        let carrier = PingCarrier::new(true);
        let pings = std::sync::Arc::clone(&carrier.pings);
        let documents = std::sync::Arc::clone(&carrier.documents);
        let client = json_rpc::RpcClient::new_with_config(carrier, client_from(&frequent))
            .expect("ping client");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while pings.load(std::sync::atomic::Ordering::Relaxed) < 1 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "transport_ping was not called"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(documents.load(std::sync::atomic::Ordering::Relaxed), 0);
        drop(client);

        let quiet = load(&[]).expect("quiet");
        let carrier = PingCarrier::new(true);
        let pings = std::sync::Arc::clone(&carrier.pings);
        let client =
            json_rpc::RpcClient::new_with_config(carrier, client_from(&quiet)).expect("quiet");
        tokio::time::sleep(period).await;
        assert_eq!(pings.load(std::sync::atomic::Ordering::Relaxed), 0);
        drop(client);

        let carrier = PingCarrier::new(false);
        let pings = std::sync::Arc::clone(&carrier.pings);
        let error = match json_rpc::RpcClient::new_with_config(carrier, client_from(&frequent)) {
            Ok(_client) => panic!("a transport without ping must not start"),
            Err(error) => error,
        };
        assert!(
            error.to_string().contains("transport ping is not available"),
            "{error}"
        );
        assert_eq!(pings.load(std::sync::atomic::Ordering::Relaxed), 0);
    }
}
