//! The `json-rpc-cli` binary on `http1` and `tcp`.

use std::{process::Command, sync::Arc, time::Duration};

use json_rpc::RpcServer;
use json_rpc_tcp::{serve, serve_http1};
use tokio::net::TcpListener;

const CLEAR_ENV: &[&str] = &[
    "JSON_RPC_DIALECT",
    "JSON_RPC_REQUEST_TIMEOUT_MS",
    "JSON_RPC_OUTBOUND_QUEUE",
    "JSON_RPC_MAX_IN_FLIGHT",
    "JSON_RPC_STREAM_BUFFER",
    "JSON_RPC_TRANSPORT",
    "JSON_RPC_BIND",
    "JSON_RPC_HOST",
    "JSON_RPC_CERT",
    "JSON_RPC_KEY",
    "JSON_RPC_CA",
    "JSON_RPC_SERVER_NAME",
    "JSON_RPC_MAX_MISSED_PONGS",
    "JSON_RPC_RECONNECT_COOLDOWN_MS",
    "JSON_RPC_TCP_NODELAY",
    "JSON_RPC_TCP_CONGESTION",
    "JSON_RPC_TCP_FASTOPEN",
    "JSON_RPC_UDP_RETRANSMIT_MS",
    "JSON_RPC_UDP_MAX_RETRANSMITS",
    "JSON_RPC_MQTT_OPERATION_TIMEOUT_MS",
    "JSON_RPC_AMQP_OPERATION_TIMEOUT_MS",
    "JSON_RPC_MQTT_URL",
    "JSON_RPC_AMQP_URL",
];

#[test]
fn http1_and_tcp_echo_the_params_line() {
    echo("http1");
    echo("tcp");
}

#[test]
fn bad_input_exits_before_connect_and_hides_parameters() {
    let runtime = runtime();
    runtime.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let hidden = r#"["secret-token"]"#;
        let broken = r#"["secret-token""#;
        let cases = [
            vec![
                "nope".to_owned(),
                addr.clone(),
                "echo".to_owned(),
                hidden.to_owned(),
            ],
            vec![
                "http1".to_owned(),
                addr.clone(),
                "echo".to_owned(),
                broken.to_owned(),
            ],
            vec![
                "http1".to_owned(),
                addr.clone(),
                "echo".to_owned(),
                hidden.to_owned(),
                "extra".to_owned(),
            ],
            vec!["http1".to_owned(), addr.clone()],
            vec![
                "tcp".to_owned(),
                "not-a-socket".to_owned(),
                "echo".to_owned(),
                hidden.to_owned(),
            ],
        ];
        for args in cases {
            let output = tokio::task::spawn_blocking(move || {
                let refs: Vec<&str> = args.iter().map(String::as_str).collect();
                run(&refs)
            })
            .await
            .unwrap();
            assert_eq!(output.status.code(), Some(1), "{output:?}");
            let stderr = String::from_utf8(output.stderr).unwrap();
            let stdout = String::from_utf8(output.stdout).unwrap();
            assert!(!stderr.contains("secret-token"), "{stderr}");
            assert!(!stdout.contains("secret-token"), "{stdout}");
        }
        let accepted = tokio::time::timeout(Duration::from_millis(100), listener.accept()).await;
        assert!(accepted.is_err());
    });
    let closed = closed_port();
    let output = run(&["tcp", &closed, "echo", r#"["secret-token"]"#]);
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(!stderr.contains("secret-token"), "{stderr}");
}

fn echo(kind: &str) {
    echo_with(kind, &[]);
}

fn echo_with(kind: &str, extra: &[(&str, &str)]) {
    let extra: Vec<(String, String)> = extra
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect();
    let runtime = runtime();
    runtime.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let protocol = echo_server();
        let output = if kind == "http1" {
            let server = serve_http1(listener, protocol).unwrap();
            let addr = server.local_addr().to_string();
            let extra = extra.clone();
            let output = tokio::task::spawn_blocking(move || {
                let pairs: Vec<(&str, &str)> = extra
                    .iter()
                    .map(|(key, value)| (key.as_str(), value.as_str()))
                    .collect();
                run_with(&["http1", &addr, "echo", r#"["ok"]"#], &pairs)
            })
            .await
            .unwrap();
            server.shutdown().await;
            output
        } else {
            let server = serve(listener, protocol).unwrap();
            let addr = server.local_addr().to_string();
            let output = tokio::task::spawn_blocking(move || {
                let pairs: Vec<(&str, &str)> = extra
                    .iter()
                    .map(|(key, value)| (key.as_str(), value.as_str()))
                    .collect();
                run_with(&["tcp", &addr, "echo", r#"["ok"]"#], &pairs)
            })
            .await
            .unwrap();
            server.shutdown().await;
            output
        };
        assert_eq!(output.status.code(), Some(0), "{output:?}");
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert_eq!(stdout.trim(), r#"["ok"]"#);
        assert!(String::from_utf8(output.stderr).unwrap().is_empty());
    });
}

fn echo_server() -> Arc<RpcServer> {
    let server = RpcServer::builder()
        .register("echo", |params| async move { Ok(params) })
        .unwrap()
        .build();
    Arc::new(server)
}

fn run(args: &[&str]) -> std::process::Output {
    run_with(args, &[])
}

fn run_with(args: &[&str], extra: &[(&str, &str)]) -> std::process::Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_json-rpc-cli"));
    command.args(args);
    for name in CLEAR_ENV {
        command.env(name, "");
    }
    command.env_remove("RUST_LOG");
    for (name, value) in extra {
        command.env(name, value);
    }
    command.output().unwrap()
}

#[test]
fn empty_and_whitespace_rust_log_do_not_log_a_body() {
    for value in ["", "   ", "\t"] {
        echo_with("tcp", &[("RUST_LOG", value)]);
    }
}

#[test]
fn invalid_rust_log_exits_before_a_connection() {
    let runtime = runtime();
    runtime.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let output = tokio::task::spawn_blocking(move || {
            run_with(
                &["tcp", &addr, "echo", r#"["ok"]"#],
                &[("RUST_LOG", "info=nope")],
            )
        })
        .await
        .unwrap();
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        let stdout = String::from_utf8(output.stdout).unwrap();
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert_eq!(stdout, "");
        assert_eq!(
            stderr,
            "error parsing level filter: expected one of \"off\", \"error\", \"warn\", \"info\", \"debug\", \"trace\", or a number 0-5\n"
        );
        assert!(!stderr.contains("Connection refused"));
        let accepted = tokio::time::timeout(Duration::from_millis(100), listener.accept()).await;
        assert!(accepted.is_err());
    });
}

#[test]
fn demo_prints_tcp_and_http1_echo_lines() {
    let output = run_with(
        &["demo"],
        &[
            ("JSON_RPC_TRANSPORT", "tcp,http1"),
            ("JSON_RPC_BIND", "127.0.0.1"),
        ],
    );
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert_eq!(stdout, "tcp [\"ok\"]\nhttp1 [\"ok\"]\n");
    assert!(String::from_utf8(output.stderr).unwrap().is_empty());
}

#[test]
fn feature_gates_fail_before_a_socket() {
    // Default `full` links these three. The not-linked text is the gate only
    // when that feature is off, and that path returns before a socket.
    #[cfg(not(feature = "mqtt"))]
    {
        let output = run(&["client", "mqtt", "127.0.0.1:9", "echo"]);
        assert_eq!(output.status.code(), Some(1), "mqtt {output:?}");
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(
            stderr.contains("rumqttc is not linked; json-rpc-iot was built without feature mqtt"),
            "mqtt {stderr}"
        );
    }
    #[cfg(not(feature = "amqp"))]
    {
        let output = run(&["client", "amqp", "127.0.0.1:9", "echo"]);
        assert_eq!(output.status.code(), Some(1), "amqp {output:?}");
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(
            stderr.contains("lapin is not linked; json-rpc-iot was built without feature amqp"),
            "amqp {stderr}"
        );
    }
    #[cfg(not(feature = "srt"))]
    {
        let output = run(&["client", "srt", "127.0.0.1:9", "echo"]);
        assert_eq!(output.status.code(), Some(1), "srt {output:?}");
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(
            stderr.contains("libsrt is not linked; json-rpc-datagram was built without feature srt"),
            "srt {stderr}"
        );
    }
    let output = run(&["client", "sctp", "127.0.0.1:9", "echo"]);
    assert_eq!(output.status.code(), Some(1), "sctp {output:?}");
    let stderr = String::from_utf8(output.stderr).unwrap();
    if stderr.contains("Connection refused") {
        assert!(
            !stderr.contains("SCTP is not available"),
            "a kernel with SCTP opens the socket: {stderr}"
        );
    } else {
        assert!(
            !stderr.contains("SCTP is not available"),
            "userspace sctp does not refuse before the socket: {stderr}"
        );
        assert!(
            !stderr.contains("SCTP connect timed out"),
            "userspace handshake returns before the CLI deadline: {stderr}"
        );
    }
    let output = run(&["server", "mqtt"]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert_eq!(
        stderr,
        "Mqtt is a broker URL on ListenPlan, not a bind address\n"
    );
}

#[test]
fn cert_path_without_a_key_path_writes_only_the_certificate() {
    let dir = std::env::temp_dir().join(format!(
        "json-rpc-cli-cert-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let cert = dir.join("cert.pem");
    let key = dir.join("key.pem");
    let output = run_with(
        &["demo"],
        &[
            ("JSON_RPC_TRANSPORT", "tcp,http1"),
            ("JSON_RPC_BIND", "127.0.0.1"),
            ("JSON_RPC_CERT", cert.to_str().unwrap()),
        ],
    );
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let pem = std::fs::read_to_string(&cert).unwrap();
    assert!(pem.contains("BEGIN CERTIFICATE"), "{pem}");
    assert!(!key.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

fn closed_port() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    address.to_string()
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .enable_time()
        .build()
        .unwrap()
}

/// Missing and empty `JSON_RPC_SRT_PASSPHRASE` close SRT before a handshake.
#[cfg(feature = "srt")]
#[test]
fn missing_srt_passphrase_stops_before_a_handshake() {
    for value in [None, Some("")] {
        let output = srt_server(value);
        assert_eq!(output.status.code(), Some(1), "{value:?} {output:?}");
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(
            stderr.contains("SRT passphrase is required"),
            "{value:?} {stderr}"
        );
        assert!(!stderr.contains("Connection refused"), "{value:?} {stderr}");
    }

    for value in [None, Some("")] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_json-rpc-cli"));
        command.args(["client", "srt", "127.0.0.1:9", "echo", r#"["ok"]"#]);
        for name in CLEAR_ENV {
            command.env(name, "");
        }
        command.env_remove("RUST_LOG");
        match value {
            Some(text) => {
                command.env("JSON_RPC_SRT_PASSPHRASE", text);
            }
            None => {
                command.env_remove("JSON_RPC_SRT_PASSPHRASE");
            }
        }
        let output = command.output().unwrap();
        assert_eq!(output.status.code(), Some(1), "{value:?} {output:?}");
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(
            stderr.contains("SRT passphrase must be 10 to 79 bytes and contain no NUL"),
            "{value:?} {stderr}"
        );
    }
}

#[cfg(feature = "srt")]
fn srt_server(passphrase: Option<&str>) -> std::process::Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_json-rpc-cli"));
    command.args(["server", "srt"]);
    for name in CLEAR_ENV {
        command.env(name, "");
    }
    command.env_remove("RUST_LOG");
    match passphrase {
        Some(value) => {
            command.env("JSON_RPC_SRT_PASSPHRASE", value);
        }
        None => {
            command.env_remove("JSON_RPC_SRT_PASSPHRASE");
        }
    }
    command.output().unwrap()
}
