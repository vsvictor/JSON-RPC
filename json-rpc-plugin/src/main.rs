//! Scaffolds one server plugin crate. The package has no dependencies.

use std::path::{Path, PathBuf};
use std::process::ExitCode;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match dispatch(args) {
        Ok(text) => {
            println!("{text}");
            ExitCode::SUCCESS
        }
        Err(text) => {
            eprintln!("{text}");
            ExitCode::from(1)
        }
    }
}

fn dispatch(mut args: Vec<String>) -> Result<String, String> {
    if args.first().is_some_and(|arg| arg == "json-rpc-plugin") {
        args.remove(0);
    }
    if args.is_empty() || (args.len() == 1 && (args[0] == "-h" || args[0] == "--help")) {
        return Ok(help_text());
    }
    if args[0] == "new" {
        return create(&args[1..]);
    }
    Err(format!("unknown command {}", args[0]))
}

fn help_text() -> String {
    "\
json-rpc-plugin new <name> --path <dir> --server <dir>

Create one plugin crate.

  new             crate name
  --path          parent directory
  --server        json-rpc-server crate directory
  --api           write the module contract
  --crate-prefix  text placed before the crate name
  --no-wire       leave manifests outside the new crate untouched
  -h, --help      this text"
        .to_owned()
}

struct Request {
    package: String,
    path: String,
    server: String,
    api: bool,
    no_wire: bool,
    type_name: String,
    method: String,
    function: String,
    env_line: String,
}

fn create(args: &[String]) -> Result<String, String> {
    let request = parse_new(args)?;
    if !Path::new(&request.server).is_dir() {
        return Err("--server is not a directory".to_owned());
    }
    let destination = Path::new(&request.path).join(&request.package);
    if destination.exists() {
        return Err(format!(
            "{} exists at {}",
            request.package,
            destination.display()
        ));
    }
    let edit = plan_edit(&request)?;
    write_crate(&destination, &request)?;
    if let Some(edit) = edit {
        std::fs::write(&edit.manifest, &edit.text).map_err(|error| error.to_string())?;
    }
    Ok(created_message(&request))
}

fn parse_new(args: &[String]) -> Result<Request, String> {
    let mut base = None;
    let mut path = None;
    let mut server = None;
    let mut prefix = String::new();
    let mut api = false;
    let mut no_wire = false;
    let mut rest = args.iter();
    while let Some(arg) = rest.next() {
        match arg.as_str() {
            "--path" => path = Some(flag_value("--path", rest.next())?),
            "--server" => server = Some(flag_value("--server", rest.next())?),
            "--crate-prefix" => prefix = flag_value("--crate-prefix", rest.next())?,
            "--api" => api = true,
            "--no-wire" => no_wire = true,
            _ => {
                if let Some(flag) = arg.strip_prefix('-') {
                    let rendered = if arg.starts_with("--") {
                        arg.clone()
                    } else {
                        format!("-{flag}")
                    };
                    return Err(format!("unknown flag {rendered}"));
                }
                if base.is_some() {
                    return Err(format!("unknown argument {arg}"));
                }
                base = Some(arg.clone());
            }
        }
    }
    let Some(path) = path else {
        return Err("missing --path".to_owned());
    };
    let Some(server) = server else {
        return Err("missing --server".to_owned());
    };
    let Some(base) = base else {
        return Err("invalid name".to_owned());
    };
    let package = if prefix.is_empty() {
        base
    } else {
        format!("{prefix}{base}")
    };
    if !valid_name(&package) {
        return Err(format!("invalid name `{package}`"));
    }
    let method = format!("{package}.ping");
    let env_prefix = env_prefix(&package);
    Ok(Request {
        type_name: pascal_case(&package),
        function: snake_case(&method),
        env_line: format!("{env_prefix}GREETING=hello\n"),
        package,
        path,
        server,
        api,
        no_wire,
        method,
    })
}

fn created_message(request: &Request) -> String {
    let files: &[&str] = if request.api {
        &[
            "Cargo.toml",
            "src/lib.rs",
            "src/api.rs",
            "src/logic.rs",
            ".env",
        ]
    } else {
        &["Cargo.toml", "src/lib.rs", "src/service.rs", ".env"]
    };
    let mut lines = Vec::with_capacity(files.len() + 1);
    lines.push(format!("created {}", request.package));
    lines.extend(files.iter().map(|file| (*file).to_owned()));
    lines.join("\n")
}

fn flag_value(flag: &str, value: Option<&String>) -> Result<String, String> {
    match value {
        Some(value) if !value.starts_with('-') => Ok(value.clone()),
        _ => Err(format!("missing {flag}")),
    }
}

fn valid_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    let Some((first, rest)) = bytes.split_first() else {
        return false;
    };
    if !first.is_ascii_lowercase() || rest.last() == Some(&b'-') {
        return false;
    }
    let mut previous_hyphen = false;
    for byte in rest {
        if byte.is_ascii_lowercase() || byte.is_ascii_digit() {
            previous_hyphen = false;
            continue;
        }
        if *byte == b'-' && !previous_hyphen {
            previous_hyphen = true;
            continue;
        }
        return false;
    }
    true
}

fn pascal_case(name: &str) -> String {
    let mut out = String::new();
    for segment in name.split('-') {
        let mut chars = segment.chars();
        let Some(first) = chars.next() else {
            continue;
        };
        out.push(first.to_ascii_uppercase());
        out.extend(chars);
    }
    out
}

fn env_prefix(package: &str) -> String {
    let mut out = String::with_capacity(package.len() + 1);
    for byte in package.bytes() {
        if byte == b'-' {
            out.push('_');
        } else {
            out.push((byte.to_ascii_uppercase()) as char);
        }
    }
    out.push('_');
    out
}

/// Same shape as the macro crate: `.`, `-`, and `_` become `_`.
fn snake_case(literal: &str) -> String {
    let chars: Vec<char> = literal.chars().collect();
    let mut out = String::new();
    for (index, ch) in chars.iter().copied().enumerate() {
        if ch == '.' || ch == '-' || ch == '_' {
            if !out.is_empty() && !out.ends_with('_') {
                out.push('_');
            }
            continue;
        }
        if ch.is_uppercase() {
            let prev = index.checked_sub(1).and_then(|i| chars.get(i)).copied();
            let next = chars.get(index + 1).copied();
            let split = match prev {
                Some(prev) if prev.is_lowercase() || prev.is_ascii_digit() => true,
                Some(prev) if prev.is_uppercase() && next.is_some_and(char::is_lowercase) => true,
                _ => false,
            };
            if split && !out.is_empty() && !out.ends_with('_') {
                out.push('_');
            }
            for lower in ch.to_lowercase() {
                out.push(lower);
            }
            continue;
        }
        out.push(ch);
    }
    out
}

fn write_crate(destination: &Path, request: &Request) -> Result<(), String> {
    if let Some(parent) = destination.parent() {
        std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;
    }
    std::fs::create_dir(destination).map_err(|error| error.to_string())?;
    let source = destination.join("src");
    std::fs::create_dir(&source).map_err(|error| error.to_string())?;
    write_file(&destination.join("Cargo.toml"), &manifest_text(request))?;
    write_file(&destination.join(".env"), &request.env_line)?;
    if request.api {
        write_file(&source.join("lib.rs"), &api_library(request))?;
        write_file(&source.join("api.rs"), &api_contract(request))?;
        write_file(&source.join("logic.rs"), &api_logic(request))?;
    } else {
        write_file(&source.join("lib.rs"), &service_library(request))?;
        write_file(&source.join("service.rs"), &service_body(request))?;
    }
    Ok(())
}

fn write_file(path: &Path, text: &str) -> Result<(), String> {
    std::fs::write(path, text).map_err(|error| error.to_string())
}

fn manifest_text(request: &Request) -> String {
    let mut text = format!(
        r#"[package]
name = {name}
version = "0.1.0"
edition = "2024"
license = "MIT OR Apache-2.0"
publish = false

[dependencies]
json-rpc-server = {{ path = {server} }}
serde = {{ version = "1", features = ["derive"] }}
serde_json = "1"
tokio = {{ version = "1", features = ["macros", "rt"] }}
"#,
        name = toml_string(&request.package),
        server = toml_string(&request.server),
    );
    if request.api {
        text.push_str("schemars = { version = \"1\", features = [\"derive\"] }\n");
    }
    text
}

fn toml_string(value: &str) -> String {
    let mut out = String::from("\"");
    for character in value.chars() {
        match character {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            other => out.push(other),
        }
    }
    out.push('"');
    out
}

fn service_library(request: &Request) -> String {
    format!("mod service;\n\npub use service::{};\n", request.type_name)
}

fn service_body(request: &Request) -> String {
    format!(
        r#"use std::sync::Arc;

use json_rpc_server::{{PluginError, PluginHandle, RpcError, RpcServer, ServerPlugin, rpc_api}};
use serde::{{Deserialize, Serialize}};

pub struct {type_name};

#[derive(Deserialize, Serialize)]
struct Ping;

impl ServerPlugin for {type_name} {{
    const NAME: &'static str = "{package}";

    async fn install(self, server: &RpcServer) -> Result<PluginHandle, PluginError> {{
        Arc::new(self).register_methods(server)?;
        Ok(PluginHandle::new())
    }}
}}

#[rpc_api]
impl {type_name} {{
    #[rpc(name = "{method}")]
    async fn ping(&self, _params: Ping) -> Result<bool, RpcError> {{
        Ok(true)
    }}
}}
"#,
        type_name = request.type_name,
        package = request.package,
        method = request.method,
    )
}

fn api_library(request: &Request) -> String {
    format!(
        "mod api;\nmod logic;\n\npub use logic::{};\n",
        request.type_name
    )
}

fn api_contract(request: &Request) -> String {
    format!(
        r#"use json_rpc_server::rpc_api;

#[rpc_api]
pub mod contract {{
    #[params(method = "{method}", result = bool)]
    pub struct PingParams {{}}
}}
"#,
        method = request.method,
    )
}

fn api_logic(request: &Request) -> String {
    format!(
        r##"use std::sync::Arc;

use json_rpc_server::{{PluginError, PluginHandle, RpcError, RpcServer, ServerPlugin}};

use crate::api::contract::{{Api, PingParams}};

pub struct {type_name};

impl ServerPlugin for {type_name} {{
    const NAME: &'static str = "{package}";

    async fn install(self, server: &RpcServer) -> Result<PluginHandle, PluginError> {{
        Arc::new(self).register_methods(server)?;
        Ok(PluginHandle::new())
    }}
}}

impl Api for {type_name} {{
    async fn {function}(&self, _params: PingParams) -> Result<bool, RpcError> {{
        Ok(true)
    }}
}}

#[cfg(test)]
mod tests {{
    use json_rpc_server::ServerPlugin;

    use super::{type_name};

    #[tokio::test(flavor = "current_thread")]
    async fn ping_returns_true() {{
        let server = json_rpc_server::RpcServer::new();
        {type_name}.install(&server).await.unwrap();
        let response = server
            .handle_bytes(
                br#"{{"jsonrpc":"2.0","method":"{method}","params":{{}},"id":1}}"#,
            )
            .await
            .expect("response");
        let value: serde_json::Value = serde_json::from_slice(&response).unwrap();
        assert_eq!(value["result"], true);
    }}
}}
"##,
        type_name = request.type_name,
        package = request.package,
        function = request.function,
        method = request.method,
    )
}

struct PlannedEdit {
    manifest: PathBuf,
    text: String,
}

const PROTECTED_MANIFESTS: [&str; 2] = [
    "/Users/victor/JSON-RPC/Cargo.toml",
    "/Users/victor/JSON-RPC-2/Cargo.toml",
];

fn plan_edit(request: &Request) -> Result<Option<PlannedEdit>, String> {
    if request.no_wire {
        return Ok(None);
    }
    let manifest = Path::new(&request.path).join("Cargo.toml");
    if !manifest.is_file() {
        return Ok(None);
    }
    if is_protected(&manifest) {
        return Ok(None);
    }
    let original = std::fs::read_to_string(&manifest).map_err(|error| error.to_string())?;
    let edited = edit_manifest(&original, &request.package)?;
    if edited == original {
        return Ok(None);
    }
    Ok(Some(PlannedEdit {
        manifest,
        text: edited,
    }))
}

fn is_protected(manifest: &Path) -> bool {
    let Ok(candidate) = manifest.canonicalize() else {
        return false;
    };
    PROTECTED_MANIFESTS.iter().any(|protected| {
        Path::new(protected)
            .canonicalize()
            .is_ok_and(|path| path == candidate)
    })
}

fn edit_manifest(text: &str, package: &str) -> Result<String, String> {
    let has_workspace = has_table(text, "workspace");
    let members = match find_members(text) {
        Ok(found) => found,
        Err(message) if has_workspace => return Err(message),
        Err(_) => None,
    };
    if has_workspace && members.is_none() {
        return Err("missing members".to_owned());
    }
    let mut edited = text.to_owned();
    if let Some((open, close)) = members {
        edited = insert_member(&edited, open, close, package);
    }
    let line = dependency_line(package);
    if has_table(&edited, "dependencies") {
        edited = insert_into_table(&edited, "dependencies", package, &line);
    } else if has_workspace {
        edited = insert_workspace_dependency(&edited, package, &line);
    }
    Ok(edited)
}

fn dependency_line(package: &str) -> String {
    format!(
        "{} = {{ path = {} }}\n",
        toml_string(package),
        toml_string(package)
    )
}

fn has_table(text: &str, name: &str) -> bool {
    text.split_inclusive('\n')
        .any(|line| header_name(line) == Some(name))
}

fn header_name(line: &str) -> Option<&str> {
    let trimmed = line.trim().trim_end_matches('\r');
    let inner = trimmed.strip_prefix('[')?.strip_suffix(']')?;
    if inner.is_empty() || inner.contains([' ', '\t', '[', ']']) {
        return None;
    }
    Some(inner)
}

fn is_section_line(line: &str) -> bool {
    line.trim().starts_with('[')
}

fn insert_workspace_dependency(text: &str, package: &str, line: &str) -> String {
    if has_table(text, "workspace.dependencies") {
        return insert_into_table(text, "workspace.dependencies", package, line);
    }
    let mut out = text.to_owned();
    if !out.ends_with('\n') {
        out.push('\n');
    }
    if !out.ends_with("\n\n") {
        out.push('\n');
    }
    out.push_str("[workspace.dependencies]\n");
    out.push_str(line);
    if !line.ends_with('\n') {
        out.push('\n');
    }
    out
}

fn insert_into_table(text: &str, table: &str, package: &str, line: &str) -> String {
    let lines: Vec<&str> = text.split_inclusive('\n').collect();
    let Some(start) = lines
        .iter()
        .position(|line| header_name(line) == Some(table))
    else {
        return text.to_owned();
    };
    let end = (start + 1..lines.len())
        .find(|&index| is_section_line(lines[index]))
        .unwrap_or(lines.len());
    if table_has_package(&lines[start + 1..end], package) {
        return text.to_owned();
    }
    let mut out = String::new();
    for line in &lines[..end] {
        out.push_str(line);
    }
    if !out.ends_with('\n') {
        out.push('\n');
    }
    out.push_str(line);
    if !line.ends_with('\n') {
        out.push('\n');
    }
    for line in &lines[end..] {
        out.push_str(line);
    }
    out
}

fn table_has_package(lines: &[&str], package: &str) -> bool {
    lines.iter().any(|line| {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            return false;
        }
        let key = trimmed.split('=').next().unwrap_or("").trim();
        key.trim_matches(|ch| ch == '"' || ch == '\'') == package
    })
}

fn insert_member(text: &str, open: usize, close: usize, package: &str) -> String {
    let body = &text[open + 1..close];
    let quoted = format!("\"{package}\"");
    let literal = format!("'{package}'");
    if body.contains(&quoted) || body.contains(&literal) {
        return text.to_owned();
    }
    let addition = if body.contains('\n') {
        let indent = member_indent(body);
        format!("{indent}{quoted},\n")
    } else if body.trim().is_empty() {
        quoted
    } else if body.trim_end().ends_with(',') {
        format!(" {quoted}")
    } else {
        format!(", {quoted}")
    };
    let mut out = String::with_capacity(text.len() + addition.len() + 1);
    let (prefix, close_index) = comma_before_close(text, open, close, body);
    out.push_str(&prefix);
    out.push_str(&addition);
    out.push_str(&text[close_index..]);
    out
}

fn comma_before_close(text: &str, open: usize, close: usize, body: &str) -> (String, usize) {
    if !body.contains('\n') {
        return (text[..close].to_owned(), close);
    }
    let trimmed_end = body.trim_end();
    if trimmed_end.is_empty() || trimmed_end.ends_with(',') {
        return (text[..close].to_owned(), close);
    }
    let cut = open + 1 + trimmed_end.len();
    let mut prefix = String::new();
    prefix.push_str(&text[..cut]);
    prefix.push(',');
    prefix.push_str(&text[cut..close]);
    (prefix, close)
}

fn member_indent(body: &str) -> String {
    for line in body.lines().rev() {
        let trimmed = line.trim_start();
        if trimmed.starts_with('"') || trimmed.starts_with('\'') {
            let width = line.len() - trimmed.len();
            return line[..width].to_owned();
        }
    }
    "    ".to_owned()
}

fn find_members(text: &str) -> Result<Option<(usize, usize)>, String> {
    let mut cursor = Cursor::new(text);
    while let Some(ch) = cursor.peek() {
        if ch == '"' {
            if !skip_basic(&mut cursor) {
                return Ok(None);
            }
            continue;
        }
        if ch == '\'' {
            if !skip_literal(&mut cursor) {
                return Ok(None);
            }
            continue;
        }
        if ch == '#' {
            skip_comment(&mut cursor);
            continue;
        }
        if cursor.starts_with("members") && is_members_key(text, cursor.index) {
            let mut look = Cursor {
                text,
                index: cursor.index + "members".len(),
            };
            look.skip_ws();
            if look.bump() == Some('=') {
                look.skip_ws();
                if look.peek() == Some('[') {
                    let open = look.index;
                    let Some(close) = matching_bracket(text, open) else {
                        return Err("missing members".to_owned());
                    };
                    return Ok(Some((open, close)));
                }
            }
        }
        cursor.bump();
    }
    Ok(None)
}

fn is_members_key(text: &str, index: usize) -> bool {
    if index > 0 {
        let prev = text[..index].chars().next_back();
        if prev.is_some_and(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-') {
            return false;
        }
    }
    let after = index + "members".len();
    text[after..]
        .chars()
        .next()
        .is_some_and(|ch| !(ch.is_ascii_alphanumeric() || ch == '_' || ch == '-'))
}

struct Cursor<'a> {
    text: &'a str,
    index: usize,
}

impl<'a> Cursor<'a> {
    fn new(text: &'a str) -> Self {
        Self { text, index: 0 }
    }

    fn rest(&self) -> &'a str {
        &self.text[self.index..]
    }

    fn peek(&self) -> Option<char> {
        self.rest().chars().next()
    }

    fn bump(&mut self) -> Option<char> {
        let ch = self.peek()?;
        self.index += ch.len_utf8();
        Some(ch)
    }

    fn starts_with(&self, prefix: &str) -> bool {
        self.rest().starts_with(prefix)
    }

    fn skip_ws(&mut self) {
        while self.peek().is_some_and(char::is_whitespace) {
            self.bump();
        }
    }
}

fn skip_basic(cursor: &mut Cursor<'_>) -> bool {
    if cursor.bump() != Some('"') {
        return false;
    }
    while let Some(ch) = cursor.bump() {
        if ch == '\\' {
            if cursor.bump().is_none() {
                return false;
            }
        } else if ch == '"' {
            return true;
        }
    }
    false
}

fn skip_literal(cursor: &mut Cursor<'_>) -> bool {
    if cursor.bump() != Some('\'') {
        return false;
    }
    while let Some(ch) = cursor.bump() {
        if ch == '\'' {
            return true;
        }
    }
    false
}

fn skip_comment(cursor: &mut Cursor<'_>) {
    while let Some(ch) = cursor.bump() {
        if ch == '\n' {
            break;
        }
    }
}

fn matching_bracket(text: &str, open: usize) -> Option<usize> {
    let mut look = Cursor { text, index: open };
    let mut depth = 0;
    loop {
        let ch = look.peek()?;
        if ch == '"' {
            if !skip_basic(&mut look) {
                return None;
            }
            continue;
        }
        if ch == '\'' {
            if !skip_literal(&mut look) {
                return None;
            }
            continue;
        }
        if ch == '#' {
            skip_comment(&mut look);
            continue;
        }
        look.bump();
        if ch == '[' {
            depth += 1;
        } else if ch == ']' {
            depth -= 1;
            if depth == 0 {
                return Some(look.index - ']'.len_utf8());
            }
        }
    }
}
