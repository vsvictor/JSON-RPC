//! Link the UIApplication entry into an apple-ios `json-rpc-cli`.
//!
//! Host builds stay a normal CLI. Device and simulator targets compile
//! `tools/ios-local-network.m` and link UIKit so Local Network permission
//! belongs to this same process.

use std::path::{Path, PathBuf};
use std::process::Command;

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=IPHONEOS_DEPLOYMENT_TARGET");
    let Ok(target) = std::env::var("TARGET") else {
        return;
    };
    let Some((sdk, arch, min_flag)) = ios_target(&target) else {
        return;
    };
    let manifest = env_path("CARGO_MANIFEST_DIR");
    let source = manifest.join("../tools/ios-local-network.m");
    println!("cargo:rerun-if-changed={}", source.display());
    let object = env_path("OUT_DIR").join("ios-local-network.o");
    compile_shell(sdk, arch, min_flag, &source, &object);
    println!("cargo:rustc-link-arg={}", object.display());
    println!("cargo:rustc-link-lib=framework=UIKit");
    println!("cargo:rustc-link-lib=framework=Foundation");
    println!("cargo:rustc-link-lib=framework=Network");
}

fn ios_target(target: &str) -> Option<(&'static str, &'static str, &'static str)> {
    if target.contains("macabi") || !target.contains("apple-ios") {
        return None;
    }
    let arch = if target.starts_with("aarch64") {
        "arm64"
    } else if target.starts_with("x86_64") {
        "x86_64"
    } else {
        return None;
    };
    if target.contains("sim") {
        Some(("iphonesimulator", arch, "-mios-simulator-version-min"))
    } else {
        Some(("iphoneos", arch, "-miphoneos-version-min"))
    }
}

fn env_path(name: &str) -> PathBuf {
    match std::env::var_os(name) {
        Some(value) => PathBuf::from(value),
        None => {
            eprintln!("missing {name}");
            std::process::exit(1);
        }
    }
}

fn deployment_target() -> String {
    match std::env::var("IPHONEOS_DEPLOYMENT_TARGET") {
        Ok(value) if !value.trim().is_empty() => value,
        _ => "17.0".to_owned(),
    }
}

fn compile_shell(sdk: &str, arch: &str, min_flag: &str, source: &Path, object: &Path) {
    let min_arg = format!("{min_flag}={}", deployment_target());
    let output = match Command::new("xcrun")
        .arg("--sdk")
        .arg(sdk)
        .arg("clang")
        .arg("-c")
        .arg("-arch")
        .arg(arch)
        .arg("-fobjc-arc")
        .arg(&min_arg)
        .arg("-o")
        .arg(object)
        .arg(source)
        .output()
    {
        Ok(output) => output,
        Err(error) => {
            eprintln!("xcrun clang failed to start: {error}");
            std::process::exit(1);
        }
    };
    if output.status.success() {
        return;
    }
    eprintln!("{}", String::from_utf8_lossy(&output.stderr));
    eprintln!("{}", String::from_utf8_lossy(&output.stdout));
    std::process::exit(1);
}
