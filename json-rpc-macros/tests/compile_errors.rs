use std::path::{Path, PathBuf};
use std::process::Command;

#[test]
fn rpc_api_rejects_reserved_alias_duplicate_and_combined_markers() {
    let macros = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let scratch = temp_dir("compile-errors");
    let target = scratch.join("target");
    let cases = [
        (
            "reserved",
            r#"
                #[rpc_api]
                impl Demo {
                    #[rpc(name = "rpc.ping")]
                    async fn ping(&self, _params: Params) -> Result<(), RpcError> {
                        Ok(())
                    }
                }
            "#,
            "rpc.",
            None,
        ),
        (
            "alias",
            r#"
                #[rpc_api(alias_prefix = "rpc.")]
                impl Demo {
                    #[rpc(name = "ping")]
                    async fn ping(&self, _params: Params) -> Result<(), RpcError> {
                        Ok(())
                    }
                }
            "#,
            "rpc.",
            None,
        ),
        (
            "duplicate",
            r#"
                #[rpc_api]
                impl Demo {
                    #[rpc(name = "demo.add")]
                    async fn left(&self, _params: Params) -> Result<(), RpcError> {
                        Ok(())
                    }
                    #[rpc(name = "demo.add")]
                    async fn right(&self, _params: Params) -> Result<(), RpcError> {
                        Ok(())
                    }
                }
            "#,
            "duplicate",
            None,
        ),
        (
            "combined",
            r#"
                #[rpc_api]
                impl Demo {
                    #[rpc(name = "demo.add", ack, stream)]
                    async fn both(&self, _params: Params, _sink: Sink) -> Result<(), RpcError> {
                        Ok(())
                    }
                }
            "#,
            "ack",
            Some("stream"),
        ),
        (
            "module_prefix",
            r#"
                #[rpc_api(alias_prefix = "rpc.")]
                mod api {
                    #[params(method = "demo.add", result = i64)]
                    struct AddParams {
                        left: i64,
                    }
                }
            "#,
            "rpc.",
            None,
        ),
    ];
    for (label, body, first, second) in cases {
        let dir = scratch.join(label);
        write_probe(&dir, &macros, label, body);
        let output = Command::new("cargo")
            .args(["check", "--offline", "--manifest-path"])
            .arg(dir.join("Cargo.toml"))
            .env("CARGO_TARGET_DIR", &target)
            .env("CARGO_INCREMENTAL", "0")
            .output()
            .expect("cargo check");
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        let rendered = format!("{stdout}{stderr}");
        assert!(!output.status.success(), "{label} compiled: {rendered}");
        assert!(
            rendered.contains(first),
            "{label} stderr missing {first}: {rendered}"
        );
        if let Some(second) = second {
            assert!(
                rendered.contains(second),
                "{label} stderr missing {second}: {rendered}"
            );
        }
    }
}

fn write_probe(dir: &Path, macros: &Path, label: &str, body: &str) {
    std::fs::create_dir_all(dir.join("src")).unwrap();
    let manifest = format!(
        r#"[package]
name = "rpc-api-probe-{label}"
version = "0.1.0"
edition = "2024"
publish = false

[dependencies]
json-rpc-macros = {{ path = {} }}
"#,
        toml_string(&macros.display().to_string())
    );
    std::fs::write(dir.join("Cargo.toml"), manifest).unwrap();
    let source = format!(
        r#"use json_rpc_macros::rpc_api;

struct Demo;
struct Params;
struct Sink;
struct RpcError;

{body}
"#
    );
    std::fs::write(dir.join("src/lib.rs"), source).unwrap();
}

fn toml_string(value: &str) -> String {
    format!("\"{}\"", value.replace('\\', "\\\\").replace('"', "\\\""))
}

fn temp_dir(label: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "json-rpc-macros-{label}-{}-{nanos}",
        std::process::id()
    ));
    assert!(outside_trees(&dir));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn outside_trees(path: &Path) -> bool {
    !path.starts_with("/Users/victor/JSON-RPC") && !path.starts_with("/Users/victor/JSON-RPC-2")
}

#[test]
fn missing_trait_method_names_the_function() {
    let macros = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let server = macros
        .parent()
        .expect("macros parent")
        .join("json-rpc-server");
    let scratch = temp_dir("missing-method");
    let target = scratch.join("target");
    let dir = scratch.join("probe");
    std::fs::create_dir_all(dir.join("src")).unwrap();
    let manifest = format!(
        r#"[package]
name = "rpc-api-probe-missing"
version = "0.1.0"
edition = "2024"
publish = false

[dependencies]
json-rpc-macros = {{ path = {macros} }}
json-rpc-server = {{ path = {server} }}
serde = {{ version = "1", features = ["derive"] }}
serde_json = "1"
schemars = {{ version = "1", features = ["derive"] }}
"#,
        macros = toml_string(&macros.display().to_string()),
        server = toml_string(&server.display().to_string()),
    );
    std::fs::write(dir.join("Cargo.toml"), manifest).unwrap();
    std::fs::write(
        dir.join("src/lib.rs"),
        r#"use json_rpc_macros::rpc_api;

#[rpc_api]
mod api {
    #[params(method = "demo.ping", result = i64)]
    pub struct PingParams {
        pub value: i64,
    }
}

struct Demo;

impl api::Api for Demo {}
"#,
    )
    .unwrap();
    // A fresh offline resolve rejects yanked crates. The workspace lock already
    // pins those versions, and the registry cache from `cargo test --locked` has them.
    let workspace_lock = macros
        .parent()
        .expect("macros parent")
        .join("Cargo.lock");
    std::fs::copy(&workspace_lock, dir.join("Cargo.lock")).expect("workspace lock");
    let output = Command::new("cargo")
        .args(["check", "--offline", "--manifest-path"])
        .arg(dir.join("Cargo.toml"))
        .env("CARGO_TARGET_DIR", &target)
        .env("CARGO_INCREMENTAL", "0")
        .output()
        .expect("cargo check");
    let rendered = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        !output.status.success(),
        "missing method compiled: {rendered}"
    );
    assert!(
        rendered.contains("demo_ping"),
        "stderr missing demo_ping: {rendered}"
    );
    std::fs::remove_dir_all(&scratch).ok();
}
