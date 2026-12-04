//! `demo`, `server`, `client`, and the positional `http1` / `tcp` call.
//!
//! A terminal success of `client` and of the positional call is one JSON line.
//! `demo` prints one `{transport} {json}` line per selected transport.

#![cfg_attr(target_os = "ios", no_main)]

use std::{
    net::{IpAddr, SocketAddr},
    time::Duration,
};
#[cfg(all(not(target_os = "ios"), not(test)))]
use std::process::ExitCode;
use std::sync::Arc;

use json_rpc::{
    CallEvent, Http1ClientTransport, Http3ClientTransport, ListenHandle, ListenPlan, QuicProfile,
    RpcClient, RpcClientConfig, RpcClientTransport, RpcServer, TcpClientTransport,
    TlsClientTransport, TransportKind, WsHttp1ClientTransport, WsHttp3ClientTransport,
    WsQuicClientTransport, WsTcpClientTransport, WsTlsClientTransport, apply_quic_profile, listen,
    prepare_pem,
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
    init_tracing()?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .enable_time()
        .build()
        .map_err(|error| error.to_string())?;
    runtime.block_on(run(command, process))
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

fn init_tracing() -> Result<(), String> {
    let filter = match std::env::var("RUST_LOG") {
        Ok(value) if !value.trim().is_empty() => value,
        _ => "off".to_owned(),
    };
    let filter =
        tracing_subscriber::EnvFilter::try_new(filter).map_err(|error| error.to_string())?;
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .try_init()
        .ok();
    Ok(())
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
        dialect: process.dialect.clone(),
        liveness: process.liveness(),
        ..RpcClientConfig::default()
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
        TransportKind::Sctp | TransportKind::WebSocketSctp => match json_rpc::sctp_unavailable() {
            Some(reason) => Err(reason.to_owned()),
            None => Ok(()),
        },
        _ => Ok(()),
    }
}

fn reject_gateway(kind: TransportKind) -> Result<(), String> {
    match kind {
        TransportKind::Mqtt
        | TransportKind::Amqp
        | TransportKind::WebSocketMqtt
        | TransportKind::WebSocketAmqp => Err(format!("{kind:?} remains with the gateway")),
        _ => Ok(()),
    }
}

fn extra_kinds(kinds: &[TransportKind]) -> Vec<TransportKind> {
    kinds
        .iter()
        .copied()
        .filter(|kind| {
            !matches!(
                kind,
                TransportKind::Tcp | TransportKind::Udp | TransportKind::Tls | TransportKind::Quic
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
        refuse_before_socket(*kind)?;
        reject_gateway(*kind)?;
    }
    let material = load_material(&process)?;
    let server = echo_server()?;
    let extras = extra_kinds(&selected);
    let mut handles = Vec::new();
    for ip in &process.bind {
        match start_listen(&server, *ip, &extras, &material).await {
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
        refuse_before_socket(*kind)?;
        reject_gateway(*kind)?;
    }
    let material = load_material(&process)?;
    let server_name = tls_name(&process);
    let server = echo_server()?;
    let extras = extra_kinds(&process.transports);
    let mut handles = Vec::new();
    for ip in &process.bind {
        match start_listen(&server, *ip, &extras, &material).await {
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

async fn start_listen(
    server: &Arc<RpcServer>,
    ip: IpAddr,
    extras: &[TransportKind],
    material: &Material,
) -> Result<ListenHandle, String> {
    let crypto =
        prepare_pem(&material.cert_pem, &material.key_pem).map_err(|error| error.to_string())?;
    let plan = ListenPlan {
        tcp: SocketAddr::new(ip, 0),
        udp: SocketAddr::new(ip, 0),
        tls: SocketAddr::new(ip, 0),
        quic: SocketAddr::new(ip, 0),
        extras: extras
            .iter()
            .map(|kind| (*kind, SocketAddr::new(ip, 0)))
            .collect(),
        srt_passphrase: srt_passphrase(),
        shutdown_deadline: Duration::from_secs(5),
    };
    listen(Arc::clone(server), plan, crypto)
        .await
        .map_err(|error| error.to_string())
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
        TransportKind::UdpLite => {
            finish(
                json_rpc::UdpLiteClientTransport::connect(address).await,
                method,
                params,
                config,
            )
            .await
        }
        TransportKind::Dccp => {
            finish(
                json_rpc::DccpClientTransport::connect(address).await,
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
        TransportKind::WebSocketUdpLite => {
            finish(
                json_rpc::WsUdpLiteClientTransport::connect(address).await,
                method,
                params,
                config,
            )
            .await
        }
        TransportKind::WebSocketDccp => {
            finish(
                json_rpc::WsDccpClientTransport::connect(address).await,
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
            let endpoint = quic_endpoint(json_rpc::QUIC_ALPN, &ca_bytes(process, material)?)?;
            let transport = json_rpc::QuicClientTransport::connect(endpoint, address, server_name)
                .await
                .map_err(show)?;
            observe(transport, method, params, config).await
        }
        TransportKind::Http3 => {
            let endpoint = quic_endpoint(json_rpc::H3_ALPN, &ca_bytes(process, material)?)?;
            let transport = Http3ClientTransport::connect(&endpoint, address, server_name)
                .await
                .map_err(show)?;
            observe(transport, method, params, config).await
        }
        TransportKind::WebSocketQuic => {
            let endpoint = quic_endpoint(json_rpc::WS_QUIC_ALPN, &ca_bytes(process, material)?)?;
            let transport = WsQuicClientTransport::connect(&endpoint, address, server_name)
                .await
                .map_err(show)?;
            observe(transport, method, params, config).await
        }
        TransportKind::WebSocketHttp3 => {
            let endpoint = quic_endpoint(json_rpc::H3_ALPN, &ca_bytes(process, material)?)?;
            let transport = WsHttp3ClientTransport::connect(&endpoint, address, server_name)
                .await
                .map_err(show)?;
            observe(transport, method, params, config).await
        }
        TransportKind::Sctp => {
            let transport = json_rpc::SctpClientTransport::connect(address)
                .await
                .map_err(show)?;
            observe(transport, method, params, config).await
        }
        TransportKind::WebSocketSctp => {
            let transport = json_rpc::WsSctpClientTransport::connect(address)
                .await
                .map_err(show)?;
            observe(transport, method, params, config).await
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
            let transport = json_rpc::WebSocketMqttClientTransport::connect_with_config(broker)
                .await
                .map_err(show)?;
            observe(transport, method, params, config).await
        } else {
            let transport = json_rpc::MqttClientTransport::connect_with_config(broker)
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
            let transport = json_rpc::WebSocketAmqpClientTransport::connect_with_config(broker)
                .await
                .map_err(show)?;
            observe(transport, method, params, config).await
        } else {
            let transport = json_rpc::AmqpClientTransport::connect_with_config(broker)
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
        &[&rustls::version::TLS12, &rustls::version::TLS13];
    let mut config = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(versions)
        .map_err(|error| error.to_string())?
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![alpn.to_vec()];
    Ok(config)
}

fn quic_endpoint(alpn: &[u8], ca_pem: &[u8]) -> Result<quinn::Endpoint, String> {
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
    let mut tls = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|error| error.to_string())?
        .with_root_certificates(roots)
        .with_no_client_auth();
    tls.alpn_protocols = vec![alpn.to_vec()];
    let mut endpoint_config = quinn::EndpointConfig::default();
    let mut transport = quinn::TransportConfig::default();
    apply_quic_profile(
        &mut endpoint_config,
        &mut transport,
        &QuicProfile::default(),
    )
    .map_err(|error| error.to_string())?;
    let crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls)
        .map_err(|error| error.to_string())?;
    let mut client_config = quinn::ClientConfig::new(Arc::new(crypto));
    client_config.transport_config(Arc::new(transport));
    let runtime = quinn::default_runtime().ok_or_else(|| "quic runtime is missing".to_owned())?;
    let socket = std::net::UdpSocket::bind((std::net::Ipv4Addr::UNSPECIFIED, 0))
        .map_err(|error| error.to_string())?;
    socket
        .set_nonblocking(true)
        .map_err(|error| error.to_string())?;
    let mut endpoint = quinn::Endpoint::new(endpoint_config, None, socket, runtime)
        .map_err(|error| error.to_string())?;
    endpoint.set_default_client_config(client_config);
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
