use std::path::{Path, PathBuf};
use std::process::Command;

#[test]
fn new_writes_a_crate_that_checks_and_repeat_reports_exists() {
    let server = server_dir();
    let parent = temp_dir("new");
    let output = run(&[
        "new",
        "demo",
        "--path",
        parent.to_str().unwrap(),
        "--server",
        server.to_str().unwrap(),
    ]);
    assert_eq!(output.status, 0, "{}", output.stderr);
    assert!(output.stdout.contains("created demo"));
    assert!(output.stdout.contains("Cargo.toml"));
    assert!(output.stdout.contains("src/lib.rs"));
    assert!(output.stdout.contains("src/service.rs"));
    assert!(output.stdout.contains(".env"));

    let crate_dir = parent.join("demo");
    assert_eq!(
        list_files(&crate_dir),
        vec![".env", "Cargo.toml", "src/lib.rs", "src/service.rs"]
    );
    let text = crate_text(&crate_dir);
    assert!(text.contains("mod service;"));
    assert!(text.contains("pub use service::Demo;"));
    assert!(text.contains("ServerPlugin"));
    assert!(text.contains("#[rpc_api]"));
    assert!(text.contains("register_methods"));
    assert!(!text.contains("register_methods_limited"));
    assert!(text.contains("demo.ping"));
    assert!(text.contains("Ok(true)"));
    assert!(text.contains("DEMO_GREETING=hello"));
    assert!(!text.contains("schemars"));
    assert!(!text.contains("anyhow"));
    assert!(!text.contains("FromSettings"));
    assert!(!text.contains("plugin_from_env"));
    assert!(!text.contains("from_dotenv"));
    let before = text;

    let again = run(&[
        "new",
        "demo",
        "--path",
        parent.to_str().unwrap(),
        "--server",
        server.to_str().unwrap(),
    ]);
    assert_eq!(again.status, 1, "{}", again.stdout);
    assert!(again.stderr.contains("exists"));
    assert_eq!(crate_text(&crate_dir), before);

    let led = temp_dir("led");
    let led_output = run(&[
        "json-rpc-plugin",
        "new",
        "demo",
        "--path",
        led.to_str().unwrap(),
        "--server",
        server.to_str().unwrap(),
    ]);
    assert_eq!(led_output.status, 0, "{}", led_output.stderr);
    let manifest = led.join("demo").join("Cargo.toml");
    assert_check(&manifest, &led.join("target"), &["check", "--offline"]);
}

#[test]
fn help_lists_the_new_flags_and_an_unknown_flag_is_named() {
    let help = run(&[]);
    assert_eq!(help.status, 0, "{}", help.stderr);
    assert!(help.stdout.contains("json-rpc-plugin"));
    assert!(help.stdout.contains("new"));
    assert!(help.stdout.contains("--path"));
    assert!(help.stdout.contains("--server"));
    for flag in ["--api", "--crate-prefix", "--no-wire"] {
        assert!(help.stdout.contains(flag), "{flag} missing from help");
    }
    for absent in ["json-rpc-2", "schemars", "FromSettings"] {
        assert!(!help.stdout.contains(absent), "{absent} in help");
    }

    let missing = run(&["new", "demo", "--server", "/tmp"]);
    assert_eq!(missing.status, 1);
    assert!(missing.stderr.contains("missing --path"));

    let unknown = run(&[
        "new",
        "demo",
        "--path",
        "/tmp",
        "--server",
        "/tmp",
        "--made-up",
    ]);
    assert_eq!(unknown.status, 1);
    assert!(unknown.stderr.contains("--made-up"));
}

#[test]
fn api_form_checks_with_tests() {
    let server = server_dir();
    let parent = temp_dir("api");
    let output = run(&[
        "new",
        "demo",
        "--api",
        "--path",
        parent.to_str().unwrap(),
        "--server",
        server.to_str().unwrap(),
    ]);
    assert_eq!(output.status, 0, "{}", output.stderr);
    let crate_dir = parent.join("demo");
    assert_eq!(
        list_files(&crate_dir),
        vec![
            ".env",
            "Cargo.toml",
            "src/api.rs",
            "src/lib.rs",
            "src/logic.rs",
        ]
    );
    let text = crate_text(&crate_dir);
    assert!(text.contains("#[params(method = \"demo.ping\", result = bool)]"));
    assert!(text.contains("async fn demo_ping"));
    assert!(text.contains("register_methods"));
    assert!(text.contains("#[tokio::test(flavor = \"current_thread\")]"));
    assert!(text.contains("Ok(true)"));
    assert!(text.contains("schemars"));
    assert!(!text.contains("FromSettings"));
    assert!(!text.contains("plugin_from_env"));
    assert!(!text.contains("from_dotenv"));
    assert!(!text.contains("src/service.rs"));
    assert_check(
        &crate_dir.join("Cargo.toml"),
        &parent.join("target"),
        &["check", "--offline", "--tests"],
    );
}

#[test]
fn crate_prefix_shapes_package_method_and_env() {
    let server = server_dir();
    let parent = temp_dir("prefix");
    let output = run(&[
        "new",
        "demo",
        "--path",
        parent.to_str().unwrap(),
        "--server",
        server.to_str().unwrap(),
        "--crate-prefix",
        "acme-",
    ]);
    assert_eq!(output.status, 0, "{}", output.stderr);
    assert!(output.stdout.contains("created acme-demo"));
    let crate_dir = parent.join("acme-demo");
    assert!(crate_dir.is_dir());
    assert!(!parent.join("demo").exists());
    let text = crate_text(&crate_dir);
    assert!(text.contains("name = \"acme-demo\""));
    assert!(text.contains("acme-demo.ping"));
    assert!(text.contains("ACME_DEMO_GREETING=hello"));
    assert!(!text.contains("schemars"));
}

#[test]
fn no_wire_leaves_the_foreign_manifest_byte_for_byte() {
    let server = server_dir();
    let parent = temp_dir("nowire");
    let manifest = parent.join("Cargo.toml");
    let body = b"[workspace]\nmembers = [\"existing\"]\nresolver = \"3\"\n";
    std::fs::write(&manifest, body).unwrap();
    let output = run(&[
        "new",
        "demo",
        "--no-wire",
        "--path",
        parent.to_str().unwrap(),
        "--server",
        server.to_str().unwrap(),
    ]);
    assert_eq!(output.status, 0, "{}", output.stderr);
    assert_eq!(std::fs::read(&manifest).unwrap(), body);
    assert!(parent.join("demo").join("src/service.rs").is_file());
}

#[test]
fn foreign_workspace_gains_a_member_and_a_path_dependency() {
    let server = server_dir();
    let parent = temp_dir("workspace");
    let manifest = parent.join("Cargo.toml");
    std::fs::write(
        &manifest,
        "[workspace]\nresolver = \"3\"\nmembers = [\n    \"existing\",\n]\n",
    )
    .unwrap();
    let root = workspace_cargo_toml();
    let before = std::fs::read(&root).unwrap();
    let output = run(&[
        "new",
        "demo",
        "--path",
        parent.to_str().unwrap(),
        "--server",
        server.to_str().unwrap(),
    ]);
    assert_eq!(output.status, 0, "{}", output.stderr);
    let edited = std::fs::read_to_string(&manifest).unwrap();
    assert!(edited.contains("\"existing\""));
    assert!(edited.contains("\"demo\""));
    assert!(edited.contains("[workspace.dependencies]"));
    assert!(edited.contains("\"demo\" = { path = \"demo\" }"));
    assert_eq!(std::fs::read(&root).unwrap(), before);
    assert!(parent.join("demo").is_dir());
}

#[test]
fn package_dependencies_gain_the_path() {
    let server = server_dir();
    let parent = temp_dir("deps");
    let manifest = parent.join("Cargo.toml");
    std::fs::write(
        &manifest,
        "[package]\nname = \"host\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[dependencies]\nserde = \"1\"\n\n[dev-dependencies]\ntokio = \"1\"\n",
    )
    .unwrap();
    let output = run(&[
        "new",
        "demo",
        "--path",
        parent.to_str().unwrap(),
        "--server",
        server.to_str().unwrap(),
    ]);
    assert_eq!(output.status, 0, "{}", output.stderr);
    let edited = std::fs::read_to_string(&manifest).unwrap();
    let dependencies = edited.split("[dev-dependencies]").next().unwrap();
    assert!(dependencies.contains("\"demo\" = { path = \"demo\" }"));
    assert!(!edited.contains("[workspace.dependencies]"));
    assert!(parent.join("demo").is_dir());
}

#[test]
fn missing_members_writes_nothing() {
    let server = server_dir();
    let parent = temp_dir("members");
    let manifest = parent.join("Cargo.toml");
    let body = "[workspace]\nresolver = \"3\"\n";
    std::fs::write(&manifest, body).unwrap();
    let output = run(&[
        "new",
        "demo",
        "--path",
        parent.to_str().unwrap(),
        "--server",
        server.to_str().unwrap(),
    ]);
    assert_eq!(output.status, 1, "{}", output.stdout);
    assert!(output.stderr.contains("members"));
    assert_eq!(std::fs::read_to_string(&manifest).unwrap(), body);
    assert!(!parent.join("demo").exists());
}

struct Output {
    status: i32,
    stdout: String,
    stderr: String,
}

fn run(args: &[&str]) -> Output {
    let bin = std::env::var("CARGO_BIN_EXE_json-rpc-plugin").unwrap();
    let output = Command::new(bin).args(args).output().unwrap();
    Output {
        status: output.status.code().unwrap_or(1),
        stdout: String::from_utf8(output.stdout).unwrap(),
        stderr: String::from_utf8(output.stderr).unwrap(),
    }
}

fn server_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../json-rpc-server")
        .canonicalize()
        .unwrap()
}

fn workspace_cargo_toml() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../Cargo.toml")
}

fn temp_dir(label: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "json-rpc-plugin-{label}-{}-{nanos}",
        std::process::id()
    ));
    assert!(
        !dir.starts_with("/Users/victor/JSON-RPC") && !dir.starts_with("/Users/victor/JSON-RPC-2")
    );
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn list_files(root: &Path) -> Vec<String> {
    let mut files = Vec::new();
    walk(root, root, &mut files);
    files.sort();
    files
}

fn walk(root: &Path, dir: &Path, files: &mut Vec<String>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        if path.is_dir() {
            walk(root, &path, files);
        } else {
            files.push(
                path.strip_prefix(root)
                    .unwrap()
                    .to_string_lossy()
                    .replace('\\', "/"),
            );
        }
    }
}

fn crate_text(root: &Path) -> String {
    list_files(root)
        .into_iter()
        .map(|relative| std::fs::read_to_string(root.join(&relative)).unwrap())
        .collect()
}

fn assert_check(manifest: &Path, target: &Path, args: &[&str]) {
    // A fresh offline resolve rejects yanked crates. The workspace lock already
    // pins those versions, and the registry cache from `cargo test --locked` has them.
    let workspace_lock = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("plugin parent")
        .join("Cargo.lock");
    let lock_dest = manifest
        .parent()
        .expect("manifest parent")
        .join("Cargo.lock");
    std::fs::copy(&workspace_lock, &lock_dest).expect("workspace lock");
    let mut command = Command::new("cargo");
    command
        .args(args)
        .arg("--manifest-path")
        .arg(manifest)
        .env("CARGO_TARGET_DIR", target)
        .env("CARGO_INCREMENTAL", "0");
    let checked = command.output().unwrap();
    assert!(
        checked.status.success(),
        "{}{}",
        String::from_utf8_lossy(&checked.stdout),
        String::from_utf8_lossy(&checked.stderr)
    );
}
