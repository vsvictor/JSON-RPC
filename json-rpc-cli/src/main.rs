//! `demo`, `server`, `client`, and the positional `http1` / `tcp` call.
//!
//! A terminal success of `client` and of the positional call is one JSON line.
//! `demo` prints one `{transport} {json}` line per selected transport.

#![cfg_attr(target_os = "ios", no_main)]

#[cfg(all(not(target_os = "ios"), not(test)))]
use std::process::ExitCode;
use std::sync::Arc;
use std::{
    net::{IpAddr, SocketAddr},
    time::Duration,
};

use json_rpc::{
    AmqpConfig, CallEvent, Dialect, DialectPreference, DialectSet, Http1ClientTransport,
    Http3ClientTransport, ListenHandle, ListenPlan, MqttConfig, RpcClient, RpcClientConfig,
    RpcClientTransport, RpcServer, TcpClientTransport, TlsClientTransport, TransportKind,
    WsHttp1ClientTransport, WsHttp3ClientTransport, WsQuicClientTransport, WsTcpClientTransport,
    WsTlsClientTransport, listen, prepare_pem,
};
use json_rpc_config::ProcessConfig;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;
use serde_json::{Value, json};

#[cfg(all(not(target_os = "ios"), not(test)))]
fn main() -> ExitCode {
    ExitCode::from(report(execute(std::env::args().skip(1))))
}

fn report(result: Result<(), String>) -> u8 {
    match result {
        Ok(()) => 0,
        Err(message) => {
            eprintln!("{message}");
            1
        }
    }
}

// SAFETY: `no_mangle` only publishes this symbol for the UIKit entry in the
// same binary. The body does not use unsafe and does not touch foreign memory.
#[cfg(target_os = "ios")]
#[unsafe(no_mangle)]
pub extern "C" fn json_rpc_cli_main() -> i32 {
    let args = match ios_arguments() {
        Ok(args) => args,
        Err(message) => {
            eprintln!("{message}");
            flush_stdio();
            return 1;
        }
    };
    let code = report(execute(args.into_iter()));
    flush_stdio();
    i32::from(code)
}

#[cfg(target_os = "ios")]
fn ios_arguments() -> Result<Vec<String>, String> {
    let mut path = std::env::temp_dir();
    path.push("json-rpc-args");
    match std::fs::read(&path) {
        Ok(bytes) => decode_arg_file(&bytes),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(error) => Err(format!("argument file: {error}")),
    }
}

#[cfg(any(target_os = "ios", test))]
fn decode_arg_file(bytes: &[u8]) -> Result<Vec<String>, String> {
    let mut offset = 0usize;
    let count = read_u32(bytes, &mut offset)?;
    if count > 64 {
        return Err("argument file is too long".to_owned());
    }
    let mut args = Vec::new();
    for index in 0..count {
        let len = read_u32(bytes, &mut offset)?;
        if len > 65_536 {
            return Err("argument file is too long".to_owned());
        }
        let len = len as usize;
        let end = offset
            .checked_add(len)
            .ok_or_else(|| "argument file is short".to_owned())?;
        if end > bytes.len() {
            return Err("argument file is short".to_owned());
        }
        let text = std::str::from_utf8(&bytes[offset..end])
            .map_err(|_| "argument file is not UTF-8".to_owned())?;
        offset = end;
        if index > 0 {
            args.push(text.to_owned());
        }
    }
    Ok(args)
}

#[cfg(any(target_os = "ios", test))]
fn read_u32(bytes: &[u8], offset: &mut usize) -> Result<u32, String> {
    let start = *offset;
    let end = start
        .checked_add(4)
        .ok_or_else(|| "argument file is short".to_owned())?;
    if end > bytes.len() {
        return Err("argument file is short".to_owned());
    }
    let mut buf = [0u8; 4];
    buf.copy_from_slice(&bytes[start..end]);
    *offset = end;
    Ok(u32::from_ne_bytes(buf))
}

#[cfg(target_os = "ios")]
fn flush_stdio() {
    let _ = std::io::Write::flush(&mut std::io::stdout());
    let _ = std::io::Write::flush(&mut std::io::stderr());
}

fn execute(args: impl Iterator<Item = String>) -> Result<(), String> {
    let command = parse_args(args)?;
    let process = ProcessConfig::from_dotenv().map_err(|error| error.to_string())?;
    let log = init_tracing()?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .enable_time()
        .build()
        .map_err(|error| error.to_string())?;
    let result = runtime.block_on(run(command, process));
    drop(log);
    result
}

async fn run(command: Command, process: ProcessConfig) -> Result<(), String> {
    match command {
        Command::Positional(call) | Command::Client(call) => {
            let material = load_material(&process)?;
            let server_name = tls_name(&process);
            let line = call_json(&call, &process, &material, &server_name).await?;
            println!("{line}");
            Ok(())
        }
        Command::Server(kinds) => serve(kinds, process).await,
        Command::Demo => demo(process).await,
    }
}

const LOG_QUEUE: usize = 1024;

struct LogGuard {
    worker: Option<tracing_appender::non_blocking::WorkerGuard>,
    dropped: tracing_appender::non_blocking::ErrorCounter,
}

impl Drop for LogGuard {
    fn drop(&mut self) {
        // Stop the worker first. The loss line is a direct write, so a full queue cannot eat it.
        drop(self.worker.take());
        let lost = self.dropped.dropped_lines();
        if lost > 0 {
            eprintln!("log queue dropped {lost}");
        }
    }
}

fn init_tracing() -> Result<LogGuard, String> {
    let filter = match std::env::var("RUST_LOG") {
        Ok(value) if !value.trim().is_empty() => value,
        _ => "off".to_owned(),
    };
    let filter =
        tracing_subscriber::EnvFilter::try_new(filter).map_err(|error| error.to_string())?;
    let (writer, worker) = tracing_appender::non_blocking::NonBlockingBuilder::default()
        .buffered_lines_limit(LOG_QUEUE)
        .lossy(true)
        .finish(std::io::stderr());
    let dropped = writer.error_counter();
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(writer)
        .try_init()
        .ok();
    Ok(LogGuard {
        worker: Some(worker),
        dropped,
    })
}

enum Command {
    Positional(Call),
    Client(Call),
    Server(Vec<TransportKind>),
    Demo,
}

struct Call {
    transport: TransportKind,
    address: SocketAddr,
    method: String,
    params: Option<Value>,
}

fn parse_args(mut args: impl Iterator<Item = String>) -> Result<Command, String> {
    let Some(first) = args.next() else {
        return Err("transport is missing".to_owned());
    };
    match first.as_str() {
        "demo" => {
            if args.next().is_some() {
                return Err("unexpected argument".to_owned());
            }
            Ok(Command::Demo)
        }
        "server" => {
            let mut kinds = Vec::new();
            for name in args {
                kinds.push(parse_transport_arg(&name)?);
            }
            Ok(Command::Server(kinds))
        }
        "client" => {
            let Some(name) = args.next() else {
                return Err("transport is missing".to_owned());
            };
            Ok(Command::Client(parse_call(name, args)?))
        }
        "http1" | "tcp" => Ok(Command::Positional(parse_call(first, args)?)),
        _ => Err("unknown transport".to_owned()),
    }
}

fn parse_transport_arg(name: &str) -> Result<TransportKind, String> {
    ProcessConfig::transport_by_name(name).ok_or_else(|| "unknown transport".to_owned())
}

fn parse_call(name: String, mut args: impl Iterator<Item = String>) -> Result<Call, String> {
    let transport = parse_transport_arg(&name)?;
    let Some(address) = args.next() else {
        return Err("address is missing".to_owned());
    };
    let address = address
        .parse::<SocketAddr>()
        .map_err(|_| "address is not a socket address".to_owned())?;
    let Some(method) = args.next() else {
        return Err("method is missing".to_owned());
    };
    if method.is_empty() {
        return Err("method is missing".to_owned());
    }
    let params_text = args.next();
    if args.next().is_some() {
        return Err("unexpected argument".to_owned());
    }
    let params = match params_text {
        None => None,
        Some(text) => {
            Some(serde_json::from_str(&text).map_err(|_| "parameters are not JSON".to_owned())?)
        }
    };
    Ok(Call {
        transport,
        address,
        method,
        params,
    })
}

fn client_config(process: &ProcessConfig) -> RpcClientConfig {
    RpcClientConfig {
        request_timeout: process.request_timeout,
        limits: process.limits.clone(),
        dialect: client_dialect(process.dialect),
        liveness: process.liveness(),
        ..RpcClientConfig::default()
    }
}

/// An offer of only `"4.0"` never sends `rpc.negotiate`. A stock server
/// rejects `"4.0"` until that call, so the CLI also offers `"2.0"`.
fn client_dialect(dialect: DialectPreference) -> DialectPreference {
    match dialect {
        DialectPreference::Offer { dialects, features }
            if dialects == DialectSet::only(Dialect::V4) =>
        {
            let mut dialects = DialectSet::v2_only();
            dialects.insert(Dialect::V4);
            DialectPreference::Offer { dialects, features }
        }
        other => other,
    }
}

fn tls_name(process: &ProcessConfig) -> String {
    if let Some(name) = &process.server_name {
        return name.clone();
    }
    let host = process
        .hosts
        .first()
        .map(String::as_str)
        .unwrap_or("localhost");
    if host.parse::<IpAddr>().is_ok() {
        "localhost".to_owned()
    } else {
        host.to_owned()
    }
}

struct Material {
    cert_pem: Vec<u8>,
    key_pem: Vec<u8>,
}

fn load_material(process: &ProcessConfig) -> Result<Material, String> {
    match (&process.cert_path, &process.key_path) {
        (Some(cert), Some(key)) => {
            if !cert.is_file() {
                return Err("JSON_RPC_CERT is missing".to_owned());
            }
            if !key.is_file() {
                return Err("JSON_RPC_KEY is missing".to_owned());
            }
            Ok(Material {
                cert_pem: std::fs::read(cert).map_err(|error| format!("JSON_RPC_CERT: {error}"))?,
                key_pem: std::fs::read(key).map_err(|error| format!("JSON_RPC_KEY: {error}"))?,
            })
        }
        (None, Some(_)) => Err("JSON_RPC_CERT is missing".to_owned()),
        (cert_path, None) => {
            let identity = rcgen::generate_simple_self_signed(vec![tls_name(process)])
                .map_err(|error| error.to_string())?;
            let cert_pem = identity.cert.pem().into_bytes();
            let key_pem = identity.key_pair.serialize_pem().into_bytes();
            if let Some(path) = cert_path {
                if let Some(parent) = path.parent() {
                    if !parent.as_os_str().is_empty() {
                        std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;
                    }
                }
                std::fs::write(path, &cert_pem).map_err(|error| error.to_string())?;
            }
            Ok(Material { cert_pem, key_pem })
        }
    }
}

fn ca_bytes(process: &ProcessConfig, material: &Material) -> Result<Vec<u8>, String> {
    let Some(path) = &process.ca_path else {
        return Ok(material.cert_pem.clone());
    };
    if !path.is_file() {
        return Err("JSON_RPC_CA is missing".to_owned());
    }
    std::fs::read(path).map_err(|error| format!("JSON_RPC_CA: {error}"))
}

fn refuse_before_socket(kind: TransportKind) -> Result<(), String> {
    match kind {
        TransportKind::Mqtt | TransportKind::WebSocketMqtt => {
            #[cfg(not(feature = "mqtt"))]
            {
                return Err(json_rpc::MQTT_NOT_LINKED.to_owned());
            }
            #[cfg(feature = "mqtt")]
            Ok(())
        }
        TransportKind::Amqp | TransportKind::WebSocketAmqp => {
            #[cfg(not(feature = "amqp"))]
            {
                return Err(json_rpc::AMQP_NOT_LINKED.to_owned());
            }
            #[cfg(feature = "amqp")]
            Ok(())
        }
        TransportKind::Srt | TransportKind::WebSocketSrt => match json_rpc::srt_unavailable() {
            Some(reason) => Err(reason),
            None => Ok(()),
        },
        TransportKind::Sctp | TransportKind::WebSocketSctp => Ok(()),
        _ => Ok(()),
    }
}

fn reject_gateway(kind: TransportKind) -> Result<(), String> {
    match kind {
        TransportKind::Mqtt
        | TransportKind::Amqp
        | TransportKind::WebSocketMqtt
        | TransportKind::WebSocketAmqp => Err(format!(
            "{kind:?} is a broker URL on ListenPlan, not a bind address"
        )),
        _ => Ok(()),
    }
}

fn screen_listen_kind(kind: TransportKind) -> Result<(), String> {
    reject_gateway(kind)?;
    refuse_before_socket(kind)
}

fn extra_kinds(kinds: &[TransportKind]) -> Vec<TransportKind> {
    kinds
        .iter()
        .copied()
        .filter(|kind| {
            !matches!(
                kind,
                TransportKind::Tcp
                    | TransportKind::Udp
                    | TransportKind::Tls
                    | TransportKind::Quic
                    | TransportKind::Mqtt
                    | TransportKind::Amqp
                    | TransportKind::WebSocketMqtt
                    | TransportKind::WebSocketAmqp
            )
        })
        .collect()
}

async fn serve(kinds: Vec<TransportKind>, process: ProcessConfig) -> Result<(), String> {
    let selected = if kinds.is_empty() {
        process.transports.clone()
    } else {
        kinds
    };
    for kind in &selected {
        screen_listen_kind(*kind)?;
    }
    let material = load_material(&process)?;
    let server = echo_server()?;
    let extras = extra_kinds(&selected);
    let brokers = broker_pair_from_env()?;
    let mut handles = Vec::new();
    for (index, ip) in process.bind.iter().enumerate() {
        let chosen = brokers_for_index(&brokers, index);
        match start_listen(&server, *ip, &extras, &material, &chosen).await {
            Ok(handle) => {
                print_bound(&handle, &extras);
                handles.push(handle);
            }
            Err(error) => {
                close_all(handles).await;
                return Err(error);
            }
        }
    }
    let interrupted = tokio::signal::ctrl_c()
        .await
        .map_err(|error| error.to_string());
    close_all(handles).await;
    interrupted
}

async fn demo(process: ProcessConfig) -> Result<(), String> {
    for kind in &process.transports {
        screen_listen_kind(*kind)?;
    }
    let material = load_material(&process)?;
    let server_name = tls_name(&process);
    let server = echo_server()?;
    let extras = extra_kinds(&process.transports);
    let brokers = broker_pair_from_env()?;
    let mut handles = Vec::new();
    for (index, ip) in process.bind.iter().enumerate() {
        let chosen = brokers_for_index(&brokers, index);
        match start_listen(&server, *ip, &extras, &material, &chosen).await {
            Ok(handle) => handles.push(handle),
            Err(error) => {
                close_all(handles).await;
                return Err(error);
            }
        }
    }
    let result = demo_calls(&handles, &process, &material, &server_name).await;
    close_all(handles).await;
    result
}

async fn demo_calls(
    handles: &[ListenHandle],
    process: &ProcessConfig,
    material: &Material,
    server_name: &str,
) -> Result<(), String> {
    let Some(handle) = handles.first() else {
        return Err("JSON_RPC_BIND is not an IP address".to_owned());
    };
    for kind in &process.transports {
        let Some(address) = handle.listener_addr(*kind) else {
            return Err(format!(
                "{} has no listener",
                ProcessConfig::transport_name(*kind)
            ));
        };
        let call = Call {
            transport: *kind,
            address,
            method: "echo".to_owned(),
            params: Some(json!(["ok"])),
        };
        let line = call_json(&call, process, material, server_name).await?;
        println!("{} {line}", ProcessConfig::transport_name(*kind));
    }
    Ok(())
}

fn echo_server() -> Result<Arc<RpcServer>, String> {
    let server = RpcServer::builder()
        .register("echo", |params| async move { Ok(params) })
        .map_err(|error| error.to_string())?
        .build();
    Ok(Arc::new(server))
}

#[derive(Clone)]
struct BrokerPair {
    mqtt: Option<MqttConfig>,
    amqp: Option<AmqpConfig>,
}

fn broker_pair(mqtt_url: Option<&str>, amqp_url: Option<&str>) -> BrokerPair {
    BrokerPair {
        mqtt: present_broker_url(mqtt_url).map(mqtt_config),
        amqp: present_broker_url(amqp_url).map(amqp_config),
    }
}

fn broker_pair_from_env() -> Result<BrokerPair, String> {
    let mqtt = read_broker_url("JSON_RPC_MQTT_URL")?;
    let amqp = read_broker_url("JSON_RPC_AMQP_URL")?;
    Ok(broker_pair(mqtt.as_deref(), amqp.as_deref()))
}

fn read_broker_url(name: &str) -> Result<Option<String>, String> {
    match std::env::var(name) {
        Ok(value) => Ok(present_broker_url(Some(&value))),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => Err(format!("{name} is not Unicode")),
    }
}

fn present_broker_url(value: Option<&str>) -> Option<String> {
    let value = value?;
    let trimmed = value.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_owned())
    }
}

fn mqtt_config(broker_url: String) -> MqttConfig {
    MqttConfig {
        broker_url,
        ..MqttConfig::default()
    }
}

fn amqp_config(broker_url: String) -> AmqpConfig {
    AmqpConfig {
        broker_url,
        ..AmqpConfig::default()
    }
}

/// Every plan of one address list gets this pair. The index does not pick a URL.
fn brokers_for_index(brokers: &BrokerPair, _index: usize) -> BrokerPair {
    brokers.clone()
}

fn listen_plan(
    ip: IpAddr,
    extras: &[TransportKind],
    brokers: &BrokerPair,
    passphrase: Option<String>,
) -> ListenPlan {
    ListenPlan {
        tcp: SocketAddr::new(ip, 0),
        udp: SocketAddr::new(ip, 0),
        tls: SocketAddr::new(ip, 0),
        quic: SocketAddr::new(ip, 0),
        extras: extras
            .iter()
            .map(|kind| (*kind, SocketAddr::new(ip, 0)))
            .collect(),
        srt_passphrase: passphrase,
        shutdown_deadline: Duration::from_secs(5),
        mqtt: brokers.mqtt.clone(),
        amqp: brokers.amqp.clone(),
    }
}

#[cfg(test)]
fn plans_for(ips: &[IpAddr], extras: &[TransportKind], brokers: &BrokerPair) -> Vec<ListenPlan> {
    ips.iter()
        .enumerate()
        .map(|(index, ip)| listen_plan(*ip, extras, &brokers_for_index(brokers, index), None))
        .collect()
}

fn hide_broker_urls(message: String, brokers: &BrokerPair) -> String {
    let mut message = message;
    if let Some(config) = &brokers.mqtt {
        message = message.replace(&config.broker_url, "<redacted>");
    }
    if let Some(config) = &brokers.amqp {
        message = message.replace(&config.broker_url, "<redacted>");
    }
    message
}

async fn start_listen(
    server: &Arc<RpcServer>,
    ip: IpAddr,
    extras: &[TransportKind],
    material: &Material,
    brokers: &BrokerPair,
) -> Result<ListenHandle, String> {
    let crypto =
        prepare_pem(&material.cert_pem, &material.key_pem).map_err(|error| error.to_string())?;
    let plan = listen_plan(ip, extras, brokers, srt_passphrase());
    listen(Arc::clone(server), plan, crypto)
        .await
        .map_err(|error| hide_broker_urls(error.to_string(), brokers))
}

/// [`start_listen`] with an explicit client-root PEM. Empty bytes keep the former path.
///
/// This does not read a new environment variable and does not pass `JSON_RPC_CA`
/// into the switch. The PEM bytes are not copied into the error.
async fn start_listen_with_client_roots(
    server: &Arc<RpcServer>,
    ip: IpAddr,
    extras: &[TransportKind],
    material: &Material,
    brokers: &BrokerPair,
    client_roots_pem: &[u8],
) -> Result<ListenHandle, String> {
    let crypto = prepare_pem(&material.cert_pem, &material.key_pem)
        .map_err(|error| error.to_string())?
        .with_client_roots(client_roots_pem);
    let plan = listen_plan(ip, extras, brokers, srt_passphrase());
    listen(Arc::clone(server), plan, crypto)
        .await
        .map_err(|error| hide_broker_urls(error.to_string(), brokers))
}

fn print_bound(handle: &ListenHandle, extras: &[TransportKind]) {
    for kind in [
        TransportKind::Tcp,
        TransportKind::Udp,
        TransportKind::Tls,
        TransportKind::Quic,
    ] {
        if let Some(address) = handle.listener_addr(kind) {
            println!("{} {address}", ProcessConfig::transport_name(kind));
        }
    }
    for kind in extras {
        if let Some(address) = handle.listener_addr(*kind) {
            println!("{} {address}", ProcessConfig::transport_name(*kind));
        }
    }
}

async fn close_all(handles: Vec<ListenHandle>) {
    for handle in handles {
        handle.close().await;
    }
}

async fn call_json(
    call: &Call,
    process: &ProcessConfig,
    material: &Material,
    server_name: &str,
) -> Result<String, String> {
    refuse_before_socket(call.transport)?;
    let value = connect_transport(
        call.transport,
        call.address,
        call.method.clone(),
        call.params.clone(),
        process,
        material,
        server_name,
    )
    .await?;
    serde_json::to_string(&value).map_err(|_| "result is not JSON".to_owned())
}

async fn connect_transport(
    kind: TransportKind,
    address: SocketAddr,
    method: String,
    params: Option<Value>,
    process: &ProcessConfig,
    material: &Material,
    server_name: &str,
) -> Result<Value, String> {
    let config = client_config(process);
    let profile = process.tcp_profile();
    match kind {
        TransportKind::Http1 => {
            let transport = Http1ClientTransport::connect(address).await.map_err(show)?;
            observe(transport, method, params, config).await
        }
        TransportKind::Tcp => {
            let (transport, _) = TcpClientTransport::connect_with(address, &profile)
                .await
                .map_err(show)?;
            observe(transport, method, params, config).await
        }
        TransportKind::Tls => {
            let tls = Arc::new(tls_config(
                json_rpc::TLS_ALPN,
                &ca_bytes(process, material)?,
            )?);
            let (transport, _) =
                TlsClientTransport::connect_with(address, server_name, tls, &profile)
                    .await
                    .map_err(show)?;
            observe(transport, method, params, config).await
        }
        TransportKind::WebSocketTcp => {
            let (transport, _) = WsTcpClientTransport::connect_with(address, &profile)
                .await
                .map_err(show)?;
            observe(transport, method, params, config).await
        }
        TransportKind::WebSocketHttp1 => {
            let transport = WsHttp1ClientTransport::connect(address)
                .await
                .map_err(show)?;
            observe(transport, method, params, config).await
        }
        TransportKind::WebSocketTls => {
            let tls = Arc::new(tls_config(b"http/1.1", &ca_bytes(process, material)?)?);
            let transport = WsTlsClientTransport::connect(address, server_name, tls)
                .await
                .map_err(show)?;
            observe(transport, method, params, config).await
        }
        TransportKind::Udp => {
            finish(
                json_rpc::UdpClientTransport::connect(address).await,
                method,
                params,
                config,
            )
            .await
        }
        TransportKind::Rtp => {
            finish(
                json_rpc::RtpClientTransport::connect(address).await,
                method,
                params,
                config,
            )
            .await
        }
        TransportKind::Rudp => {
            finish(
                json_rpc::RudpClientTransport::connect(address).await,
                method,
                params,
                config,
            )
            .await
        }
        TransportKind::WebSocketUdp => {
            finish(
                json_rpc::WsUdpClientTransport::connect(address).await,
                method,
                params,
                config,
            )
            .await
        }
        TransportKind::WebSocketRtp => {
            finish(
                json_rpc::WsRtpClientTransport::connect(address).await,
                method,
                params,
                config,
            )
            .await
        }
        TransportKind::WebSocketRudp => {
            finish(
                json_rpc::WsRudpClientTransport::connect(address).await,
                method,
                params,
                config,
            )
            .await
        }
        TransportKind::Coap => {
            finish(
                json_rpc::CoapClientTransport::connect(address).await,
                method,
                params,
                config,
            )
            .await
        }
        TransportKind::WebSocketCoap => {
            finish(
                json_rpc::WebSocketCoapClientTransport::connect(address).await,
                method,
                params,
                config,
            )
            .await
        }
        TransportKind::Quic => {
            let endpoint = open_quic(json_rpc::QUIC_ALPN, &ca_bytes(process, material)?)?;
            let transport = json_rpc::QuicClientTransport::connect(endpoint, address, server_name)
                .await
                .map_err(show)?;
            observe(transport, method, params, config).await
        }
        TransportKind::Http3 => {
            let endpoint = open_quic(json_rpc::H3_ALPN, &ca_bytes(process, material)?)?;
            let transport = Http3ClientTransport::connect(&endpoint, address, server_name)
                .await
                .map_err(show)?;
            observe(transport, method, params, config).await
        }
        TransportKind::WebSocketQuic => {
            let endpoint = open_quic(json_rpc::WS_QUIC_ALPN, &ca_bytes(process, material)?)?;
            let transport = WsQuicClientTransport::connect(&endpoint, address, server_name)
                .await
                .map_err(show)?;
            observe(transport, method, params, config).await
        }
        TransportKind::WebSocketHttp3 => {
            let endpoint = open_quic(json_rpc::H3_ALPN, &ca_bytes(process, material)?)?;
            let transport = WsHttp3ClientTransport::connect(&endpoint, address, server_name)
                .await
                .map_err(show)?;
            observe(transport, method, params, config).await
        }
        TransportKind::Sctp => {
            if sctp_crate_path() {
                let transport = connect_sctp(
                    config.request_timeout,
                    json_rpc::IpSctpClientTransport::connect(address),
                )
                .await?;
                observe(transport, method, params, config).await
            } else if json_rpc::sctp_bind_rejected() || json_rpc::sctp_unavailable().is_some() {
                let transport = connect_sctp(
                    config.request_timeout,
                    json_rpc::UdpSctpClientTransport::connect(address),
                )
                .await?;
                observe(transport, method, params, config).await
            } else {
                let transport = connect_sctp(
                    config.request_timeout,
                    json_rpc::SctpClientTransport::connect(address),
                )
                .await?;
                observe(transport, method, params, config).await
            }
        }
        TransportKind::WebSocketSctp => {
            if json_rpc::sctp_bind_rejected() || json_rpc::sctp_unavailable().is_some() {
                let transport = connect_sctp(
                    config.request_timeout,
                    json_rpc::WsUdpSctpClientTransport::connect(address),
                )
                .await?;
                observe(transport, method, params, config).await
            } else {
                let transport = connect_sctp(
                    config.request_timeout,
                    json_rpc::WsSctpClientTransport::connect(address),
                )
                .await?;
                observe(transport, method, params, config).await
            }
        }
        TransportKind::Mqtt => connect_mqtt(address, method, params, process, config, false).await,
        TransportKind::WebSocketMqtt => {
            connect_mqtt(address, method, params, process, config, true).await
        }
        TransportKind::Amqp => connect_amqp(address, method, params, process, config, false).await,
        TransportKind::WebSocketAmqp => {
            connect_amqp(address, method, params, process, config, true).await
        }
        TransportKind::Srt => connect_srt(address, method, params, config, false).await,
        TransportKind::WebSocketSrt => connect_srt(address, method, params, config, true).await,
    }
}

fn sctp_crate_path() -> bool {
    std::env::var_os("JSON_RPC_SCTP_CRATE_PATH").is_some()
}

async fn connect_sctp<T>(
    timeout: Duration,
    connect: impl std::future::Future<Output = Result<T, json_rpc::TransportError>>,
) -> Result<T, String> {
    // The association wait sits inside connect. `request_timeout` otherwise
    // starts only after the socket is up. Dropping this future cancels that wait.
    match tokio::time::timeout(timeout, connect).await {
        Ok(result) => result.map_err(show),
        Err(_elapsed) => Err(format!(
            "SCTP connect timed out after {}ms",
            timeout.as_millis()
        )),
    }
}

async fn finish<T>(
    transport: Result<T, json_rpc::TransportError>,
    method: String,
    params: Option<Value>,
    config: RpcClientConfig,
) -> Result<Value, String>
where
    T: RpcClientTransport,
{
    observe(transport.map_err(show)?, method, params, config).await
}

async fn connect_mqtt(
    address: SocketAddr,
    method: String,
    params: Option<Value>,
    process: &ProcessConfig,
    config: RpcClientConfig,
    websocket: bool,
) -> Result<Value, String> {
    #[cfg(not(feature = "mqtt"))]
    {
        let _ = (address, method, params, process, config, websocket);
        Err(json_rpc::MQTT_NOT_LINKED.to_owned())
    }
    #[cfg(feature = "mqtt")]
    {
        let mut broker = json_rpc::MqttConfig::for_address(address);
        broker.operation_timeout = process.mqtt_operation_timeout;
        if websocket {
            let transport = json_rpc::WebSocketMqttClientTransport::connect_v5_with_config(broker)
                .await
                .map_err(show)?;
            observe(transport, method, params, config).await
        } else {
            let transport = json_rpc::MqttClientTransport::connect_v5_with_config(broker)
                .await
                .map_err(show)?;
            observe(transport, method, params, config).await
        }
    }
}

async fn connect_amqp(
    address: SocketAddr,
    method: String,
    params: Option<Value>,
    process: &ProcessConfig,
    config: RpcClientConfig,
    websocket: bool,
) -> Result<Value, String> {
    #[cfg(not(feature = "amqp"))]
    {
        let _ = (address, method, params, process, config, websocket);
        Err(json_rpc::AMQP_NOT_LINKED.to_owned())
    }
    #[cfg(feature = "amqp")]
    {
        let mut broker = json_rpc::AmqpConfig::for_address(address);
        broker.operation_timeout = process.amqp_operation_timeout;
        if websocket {
            let transport = json_rpc::WebSocketAmqpClientTransport::connect_v1_with_config(broker)
                .await
                .map_err(show)?;
            observe(transport, method, params, config).await
        } else {
            let transport = json_rpc::AmqpClientTransport::connect_v1_with_config(broker)
                .await
                .map_err(show)?;
            observe(transport, method, params, config).await
        }
    }
}

async fn connect_srt(
    address: SocketAddr,
    method: String,
    params: Option<Value>,
    config: RpcClientConfig,
    websocket: bool,
) -> Result<Value, String> {
    #[cfg(not(feature = "srt"))]
    {
        let _ = (address, method, params, config, websocket);
        Err(json_rpc::srt_unavailable().unwrap_or_else(|| {
            "libsrt is not linked; json-rpc-datagram was built without feature srt".to_owned()
        }))
    }
    #[cfg(feature = "srt")]
    {
        let passphrase = srt_passphrase().unwrap_or_default();
        if websocket {
            let transport = json_rpc::WsSrtClientTransport::connect(address, &passphrase)
                .await
                .map_err(show)?;
            observe(transport, method, params, config).await
        } else {
            let transport = json_rpc::SrtClientTransport::connect(address, &passphrase)
                .await
                .map_err(show)?;
            observe(transport, method, params, config).await
        }
    }
}

/// `JSON_RPC_SRT_PASSPHRASE` is the listener secret. libsrt accepts 10 to 79 bytes.
/// Unset leaves the listener closed and the caller with an empty passphrase.
fn srt_passphrase() -> Option<String> {
    match std::env::var("JSON_RPC_SRT_PASSPHRASE") {
        Ok(value) if !value.is_empty() => Some(value),
        _ => None,
    }
}

fn tls_config(alpn: &[u8], ca_pem: &[u8]) -> Result<rustls::ClientConfig, String> {
    let mut roots = rustls::RootCertStore::empty();
    let mut count = 0_usize;
    for item in CertificateDer::pem_slice_iter(ca_pem) {
        let cert = item.map_err(|error| error.to_string())?;
        roots.add(cert).map_err(|error| error.to_string())?;
        count += 1;
    }
    if count == 0 {
        return Err("empty PEM".to_owned());
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let versions: &[&rustls::SupportedProtocolVersion] =
        &[&rustls::version::TLS13];
    let mut config = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(versions)
        .map_err(|error| error.to_string())?
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![alpn.to_vec()];
    Ok(config)
}

fn open_quic(alpn: &[u8], ca_pem: &[u8]) -> Result<json_rpc::Endpoint, String> {
    let mut trust = json_rpc::QuicClientTrust::new();
    trust.replace_roots(ca_pem).map_err(show)?;
    let (endpoint, _report) = trust
        .endpoint(alpn, &json_rpc::QuicProfile::default())
        .map_err(show)?;
    Ok(endpoint)
}

async fn observe<T>(
    transport: T,
    method: String,
    params: Option<Value>,
    config: RpcClientConfig,
) -> Result<Value, String>
where
    T: RpcClientTransport,
{
    let client = RpcClient::new_with_config(transport, config).map_err(show)?;
    let mut events = client
        .request_observed(method, params, None)
        .await
        .map_err(show)?;
    while let Some(event) = events.recv().await {
        match event {
            CallEvent::Ack { .. } | CallEvent::Chunk { .. } => {}
            CallEvent::Success(value) => return Ok(value),
            CallEvent::Failure(error) => {
                return Err(format!("remote error {}: {}", error.code, error.message));
            }
        }
    }
    Err("call ended without a terminal event".to_owned())
}

fn show(error: impl std::fmt::Display) -> String {
    error.to_string()
}

#[cfg(test)]
mod broker_plan {
    use json_rpc::TransportKind;

    #[test]
    fn broker_kinds_are_rejected_before_listen_and_stay_out_of_extras() {
        for kind in [
            TransportKind::Mqtt,
            TransportKind::Amqp,
            TransportKind::WebSocketMqtt,
            TransportKind::WebSocketAmqp,
        ] {
            let error = super::screen_listen_kind(kind).unwrap_err();
            assert_eq!(
                error,
                format!("{kind:?} is a broker URL on ListenPlan, not a bind address")
            );
            assert!(!error.contains("gateway"));
        }
        #[cfg(not(feature = "mqtt"))]
        {
            let error = super::refuse_before_socket(TransportKind::Mqtt).unwrap_err();
            assert_eq!(error, json_rpc::MQTT_NOT_LINKED);
        }
        #[cfg(not(feature = "amqp"))]
        {
            let error = super::refuse_before_socket(TransportKind::Amqp).unwrap_err();
            assert_eq!(error, json_rpc::AMQP_NOT_LINKED);
        }
        let extras = super::extra_kinds(&[
            TransportKind::Tcp,
            TransportKind::Mqtt,
            TransportKind::Http1,
            TransportKind::Amqp,
            TransportKind::WebSocketMqtt,
            TransportKind::WebSocketAmqp,
        ]);
        assert_eq!(extras, vec![TransportKind::Http1]);
        let url = "mqtt://broker.example:1883";
        let brokers = super::broker_pair(Some(url), None);
        let error = super::screen_listen_kind(TransportKind::Mqtt).unwrap_err();
        assert_eq!(
            error,
            "Mqtt is a broker URL on ListenPlan, not a bind address"
        );
        assert!(!error.contains("gateway"));
        let plans = super::plans_for(&[std::net::IpAddr::from([127, 0, 0, 1])], &extras, &brokers);
        assert!(
            plans[0]
                .extras
                .iter()
                .all(|(kind, _)| *kind != TransportKind::Mqtt)
        );
        assert_eq!(plans[0].mqtt.as_ref().unwrap().broker_url, url);
    }

    #[test]
    fn blank_broker_urls_stay_unset_and_a_real_url_is_not_the_default() {
        for urls in [None, Some(""), Some("  "), Some("\n\t")] {
            let brokers = super::broker_pair(urls, urls);
            assert!(brokers.mqtt.is_none());
            assert!(brokers.amqp.is_none());
        }
        let mqtt_url = "  mqtt://broker.example:1883  ";
        let amqp_url = " amqp://caller:secret@broker.example:5672/%2f ";
        let brokers = super::broker_pair(Some(mqtt_url), Some(amqp_url));
        let mqtt = brokers.mqtt.expect("mqtt");
        assert_eq!(mqtt.broker_url, "mqtt://broker.example:1883");
        assert_eq!(mqtt.request_topic, "json-rpc/requests");
        assert_ne!(mqtt.broker_url, json_rpc::MqttConfig::default().broker_url);
        let amqp = brokers.amqp.expect("amqp");
        assert_eq!(
            amqp.broker_url,
            "amqp://caller:secret@broker.example:5672/%2f"
        );
        assert_eq!(amqp.request_queue, "json-rpc.requests");
        assert_ne!(amqp.broker_url, json_rpc::AmqpConfig::default().broker_url);
    }

    #[test]
    fn only_v4_also_offers_2_so_negotiate_can_run() {
        use json_rpc::{Dialect, DialectPreference, DialectSet, FeatureSet};

        let only = DialectPreference::Offer {
            dialects: DialectSet::only(Dialect::V4),
            features: FeatureSet::default(),
        };
        let dialect = super::client_dialect(only);
        let DialectPreference::Offer { dialects, .. } = dialect else {
            panic!("only 4.0 became StayV2");
        };
        assert!(dialects.contains(Dialect::V2));
        assert!(dialects.contains(Dialect::V4));
        assert!(!dialects.contains(Dialect::V3));
        assert_eq!(
            super::client_dialect(DialectPreference::StayV2),
            DialectPreference::StayV2
        );
    }

    #[test]
    fn two_bind_addresses_share_one_broker_url() {
        let ips = [
            std::net::IpAddr::from([127, 0, 0, 1]),
            std::net::IpAddr::from([127, 0, 0, 2]),
        ];
        let mqtt_url = "mqtt://broker.example:1883";
        let amqp_url = "amqp://caller:secret@broker.example:5672/%2f";
        let guest = json_rpc::AmqpConfig::default().broker_url;
        let both = super::plans_for(
            &ips,
            &[],
            &super::broker_pair(Some(mqtt_url), Some(amqp_url)),
        );
        assert_eq!(both.len(), 2);
        for plan in &both {
            assert_eq!(plan.mqtt.as_ref().unwrap().broker_url, mqtt_url);
            assert_eq!(plan.amqp.as_ref().unwrap().broker_url, amqp_url);
            assert_ne!(plan.amqp.as_ref().unwrap().broker_url, guest);
        }
        let mqtt_only = super::plans_for(&ips, &[], &super::broker_pair(Some(mqtt_url), None));
        for plan in &mqtt_only {
            assert_eq!(plan.mqtt.as_ref().unwrap().broker_url, mqtt_url);
            assert!(plan.amqp.is_none());
        }
        let amqp_only = super::plans_for(&ips, &[], &super::broker_pair(None, Some(amqp_url)));
        for plan in &amqp_only {
            assert!(plan.mqtt.is_none());
            assert_eq!(plan.amqp.as_ref().unwrap().broker_url, amqp_url);
            assert!(!plan.amqp.as_ref().unwrap().broker_url.contains("guest"));
        }
        for urls in [None, Some(""), Some("  "), Some("\n\t")] {
            let plans = super::plans_for(&ips, &[], &super::broker_pair(urls, urls));
            assert_eq!(plans.len(), 2);
            for plan in &plans {
                assert!(plan.mqtt.is_none());
                assert!(plan.amqp.is_none());
            }
        }
    }

    #[cfg(not(any(feature = "mqtt", feature = "amqp")))]
    #[test]
    fn mqtt_url_without_the_feature_is_the_unlinked_text() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(async {
            let identity =
                rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
            let material = super::Material {
                cert_pem: identity.cert.pem().into_bytes(),
                key_pem: identity.key_pair.serialize_pem().into_bytes(),
            };
            let server = super::echo_server().unwrap();
            let url = "mqtt://127.0.0.1:9";
            let brokers = super::broker_pair(Some(url), None);
            let error = match super::start_listen(
                &server,
                std::net::IpAddr::from([127, 0, 0, 1]),
                &[],
                &material,
                &brokers,
            )
            .await
            {
                Ok(handle) => {
                    handle.close().await;
                    panic!("mqtt feature off still returned listeners");
                }
                Err(error) => error,
            };
            assert_eq!(error, json_rpc::MQTT_NOT_LINKED);
            assert!(!error.contains("gateway"));
            assert!(!error.contains(url));
            let amqp_url = "amqp://127.0.0.1:9";
            let brokers = super::broker_pair(None, Some(amqp_url));
            let error = match super::start_listen(
                &server,
                std::net::IpAddr::from([127, 0, 0, 1]),
                &[],
                &material,
                &brokers,
            )
            .await
            {
                Ok(handle) => {
                    handle.close().await;
                    panic!("amqp feature off still returned listeners");
                }
                Err(error) => error,
            };
            assert_eq!(error, json_rpc::AMQP_NOT_LINKED);
            assert!(!error.contains(amqp_url));
        });
    }

    #[test]
    fn explicit_client_roots_do_not_read_json_rpc_ca() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(async {
            let identity =
                rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
            let material = super::Material {
                cert_pem: identity.cert.pem().into_bytes(),
                key_pem: identity.key_pair.serialize_pem().into_bytes(),
            };
            let server = super::echo_server().unwrap();
            let roots = b"not-a-certificate SECRET-ROOTS";
            let error = match super::start_listen_with_client_roots(
                &server,
                std::net::IpAddr::from([127, 0, 0, 1]),
                &[],
                &material,
                &super::broker_pair(None, None),
                roots,
            )
            .await
            {
                Ok(handle) => {
                    handle.close().await;
                    panic!("bad PEM kept the listeners");
                }
                Err(error) => error,
            };
            assert_eq!(error, "empty PEM");
            assert!(!error.contains("SECRET-ROOTS"));
            assert!(!error.contains("JSON_RPC_CA"));
        });
    }
}

#[cfg(test)]
mod arg_file {
    #[test]
    fn skips_the_program_name() {
        let mut bytes = Vec::new();
        let args = [
            "json-rpc-cli",
            "client",
            "mqtt",
            "192.168.0.95:1883",
            "echo",
            "[\"ok\"]",
        ];
        bytes.extend_from_slice(&(u32::try_from(args.len()).unwrap()).to_ne_bytes());
        for arg in args {
            bytes.extend_from_slice(&(u32::try_from(arg.len()).unwrap()).to_ne_bytes());
            bytes.extend_from_slice(arg.as_bytes());
        }
        let parsed = super::decode_arg_file(&bytes).unwrap();
        assert_eq!(
            parsed,
            vec!["client", "mqtt", "192.168.0.95:1883", "echo", "[\"ok\"]"]
        );
    }

    #[test]
    fn short_file_is_an_error() {
        assert!(super::decode_arg_file(&[]).is_err());
    }
}

#[cfg(test)]
mod log_queue {
    use std::io::Write;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Condvar, Mutex};
    use std::time::{Duration, Instant};

    /// Depth of the witness queue. Production `init_tracing` stays at 1024.
    const WITNESS_LIMIT: usize = 1;

    struct Hold {
        inside: Arc<AtomicBool>,
        release: Arc<(Mutex<bool>, Condvar)>,
    }

    impl Write for Hold {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.inside.store(true, Ordering::SeqCst);
            let (lock, cv) = &*self.release;
            let mut go = lock.lock().expect("log witness lock");
            while !*go {
                go = cv.wait(go).expect("log witness wait");
            }
            self.inside.store(false, Ordering::SeqCst);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    struct Release(Arc<(Mutex<bool>, Condvar)>);

    impl Drop for Release {
        fn drop(&mut self) {
            let (lock, cv) = &*self.0;
            let mut go = lock.lock().expect("log witness lock");
            *go = true;
            cv.notify_all();
        }
    }

    fn open_held() -> (
        tracing_appender::non_blocking::NonBlocking,
        tracing_appender::non_blocking::WorkerGuard,
        tracing_appender::non_blocking::ErrorCounter,
        Arc<AtomicBool>,
        Release,
    ) {
        let inside = Arc::new(AtomicBool::new(false));
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let hold = Hold {
            inside: Arc::clone(&inside),
            release: Arc::clone(&gate),
        };
        let (mut writer, worker) = tracing_appender::non_blocking::NonBlockingBuilder::default()
            .buffered_lines_limit(WITNESS_LIMIT)
            .lossy(true)
            .finish(hold);
        let counter = writer.error_counter();
        let started = Instant::now();
        while !inside.load(Ordering::SeqCst) || counter.dropped_lines() == 0 {
            writer.write_all(b"x\n").expect("write");
            if started.elapsed() > Duration::from_secs(2) {
                panic!(
                    "consumer inside={}, dropped={}",
                    inside.load(Ordering::SeqCst),
                    counter.dropped_lines()
                );
            }
            if !inside.load(Ordering::SeqCst) {
                std::thread::yield_now();
            }
        }
        (writer, worker, counter, inside, Release(gate))
    }

    fn rerun(test: &str) -> std::process::Output {
        std::process::Command::new(std::env::current_exe().expect("test binary"))
            .arg(test)
            .arg("--exact")
            .arg("--nocapture")
            .arg("--test-threads=1")
            .env("JSON_RPC_LOG_GUARD_CHILD", "1")
            .output()
            .expect("rerun log guard witness")
    }

    #[test]
    fn a_blocked_consumer_does_not_hold_the_producer() {
        assert_eq!(super::LOG_QUEUE, 1024);
        let (mut writer, _worker, counter, inside, _release) = open_held();
        let (tx, rx) = std::sync::mpsc::channel();
        let producer = std::thread::spawn(move || {
            let started = Instant::now();
            for _ in 0..32 {
                writer.write_all(b"y\n").expect("write");
            }
            tx.send(started.elapsed()).ok();
        });
        rx.recv_timeout(Duration::from_secs(1))
            .expect("producer blocked while the consumer stood");
        producer.join().expect("producer");
        assert!(inside.load(Ordering::SeqCst));
        assert!(counter.dropped_lines() > 0);
    }

    #[test]
    fn zero_losses_write_nothing() {
        if std::env::var_os("JSON_RPC_LOG_GUARD_CHILD").is_some() {
            let (mut writer, worker) =
                tracing_appender::non_blocking::NonBlockingBuilder::default()
                    .buffered_lines_limit(WITNESS_LIMIT)
                    .lossy(true)
                    .finish(std::io::sink());
            let dropped = writer.error_counter();
            writer.write_all(b"quiet\n").expect("write");
            assert_eq!(dropped.dropped_lines(), 0);
            drop(writer);
            drop(super::LogGuard {
                worker: Some(worker),
                dropped,
            });
            return;
        }
        let output = rerun("log_queue::zero_losses_write_nothing");
        let stdout = String::from_utf8(output.stdout).unwrap();
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(output.status.success(), "{stdout}{stderr}");
        assert!(stderr.trim().is_empty(), "{stderr}");
        assert!(!stdout.contains("log queue dropped"), "{stdout}");
    }

    #[test]
    fn losses_write_one_stderr_line() {
        if std::env::var_os("JSON_RPC_LOG_GUARD_CHILD").is_some() {
            let (writer, worker, counter, inside, release) = open_held();
            assert!(inside.load(Ordering::SeqCst));
            assert!(counter.dropped_lines() > 0);
            drop(writer);
            drop(release);
            drop(super::LogGuard {
                worker: Some(worker),
                dropped: counter,
            });
            return;
        }
        let output = rerun("log_queue::losses_write_one_stderr_line");
        let stdout = String::from_utf8(output.stdout).unwrap();
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(output.status.success(), "{stdout}{stderr}");
        let lines: Vec<&str> = stderr
            .lines()
            .filter(|line| line.starts_with("log queue dropped "))
            .collect();
        assert_eq!(lines.len(), 1, "{stderr}");
        let lost: usize = lines[0]
            .rsplit(' ')
            .next()
            .unwrap()
            .parse()
            .expect("loss count");
        assert!(lost > 0, "{stderr}");
        assert!(!stdout.contains("log queue dropped"), "{stdout}");
    }
}

#[cfg(test)]
mod sctp_deadline {
    use std::time::{Duration, Instant};

    #[test]
    fn deadline_returns_and_a_ready_error_stays() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let timeout = Duration::from_millis(50);
        let started = Instant::now();
        let error = runtime
            .block_on(super::connect_sctp(
                timeout,
                std::future::pending::<Result<(), json_rpc::TransportError>>(),
            ))
            .unwrap_err();
        assert_eq!(error, "SCTP connect timed out after 50ms");
        assert!(started.elapsed() < Duration::from_secs(2), "{error}");

        let started = Instant::now();
        let error = runtime
            .block_on(super::connect_sctp(
                Duration::from_secs(20),
                std::future::ready(Err::<(), json_rpc::TransportError>(
                    json_rpc::TransportError::new("Protocol not available (os error 92)"),
                )),
            ))
            .unwrap_err();
        assert_eq!(error, "Protocol not available (os error 92)");
        assert!(started.elapsed() < Duration::from_millis(500), "{error}");
    }
}
