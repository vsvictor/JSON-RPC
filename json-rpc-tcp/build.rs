//! Read `SCTP_ACCEPT_ZERO_CHECKSUM` from the platform header.
//!
//! The crate does not assign this option number. When the macro is absent,
//! the build leaves it unset and the profile gate fails before `socket`.

use std::fs;
use std::path::PathBuf;
use std::process::Command;

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=CC");
    if let Some(number) = probe() {
        println!("cargo:rustc-env=JSON_RPC_2_SCTP_ACCEPT_ZERO_CHECKSUM={number}");
    }
}

fn probe() -> Option<i32> {
    let compiler = std::env::var("CC").unwrap_or_else(|_| "cc".to_string());
    for header in ["netinet/sctp.h", "linux/sctp.h"] {
        if let Some(number) = preprocess(&compiler, header) {
            return Some(number);
        }
    }
    if compiler != "clang" {
        for header in ["netinet/sctp.h", "linux/sctp.h"] {
            if let Some(number) = preprocess("clang", header) {
                return Some(number);
            }
        }
    }
    None
}

fn preprocess(compiler: &str, header: &str) -> Option<i32> {
    let out_dir = PathBuf::from(std::env::var_os("OUT_DIR")?);
    let path = out_dir.join("sctp_accept_zero_checksum_probe.c");
    let source = format!(
        "#include <{header}>\n#ifndef SCTP_ACCEPT_ZERO_CHECKSUM\n#error jsonrpc_sctp_accept_zero_checksum_missing\n#endif\njsonrpc_sctp_opt_number SCTP_ACCEPT_ZERO_CHECKSUM\n"
    );
    fs::write(&path, source).ok()?;
    let output = Command::new(compiler).arg("-E").arg(&path).output().ok()?;
    if !output.status.success() {
        return None;
    }
    parse_probe(&String::from_utf8(output.stdout).ok()?)
}

fn parse_probe(stdout: &str) -> Option<i32> {
    for line in stdout.lines() {
        let Some((_, rest)) = line.split_once("jsonrpc_sctp_opt_number") else {
            continue;
        };
        let token = rest.split_whitespace().next()?;
        let token = token.trim_matches(|c| c == '(' || c == ')');
        let token = token.trim_end_matches(['u', 'U', 'l', 'L']);
        let number = if let Some(hex) = token
            .strip_prefix("0x")
            .or_else(|| token.strip_prefix("0X"))
        {
            i32::from_str_radix(hex, 16).ok()?
        } else {
            token.parse::<i32>().ok()?
        };
        if number > 0 {
            return Some(number);
        }
    }
    None
}
