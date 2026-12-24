use std::env;
use std::path::PathBuf;
use std::process::Command;

fn main() {
    println!("cargo::rustc-check-cfg=cfg(kamiai_has_apple_fm_sdk)");
    println!("cargo::rerun-if-changed=swift/AppleFoundationModelsBridge.swift");

    let feature_enabled = env::var_os("CARGO_FEATURE_APPLE_FOUNDATION_MODELS").is_some();
    let target_os = env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    if !feature_enabled || target_os != "macos" {
        return;
    }

    let sdk_output = Command::new("xcrun").args(["--show-sdk-path"]).output();
    let Ok(sdk_output) = sdk_output else {
        return;
    };
    if !sdk_output.status.success() {
        return;
    }
    let sdk_path = String::from_utf8_lossy(&sdk_output.stdout)
        .trim()
        .to_string();
    let fm_framework =
        PathBuf::from(&sdk_path).join("System/Library/Frameworks/FoundationModels.framework");
    if !fm_framework.exists() {
        return;
    }

    let target_arch = env::var("CARGO_CFG_TARGET_ARCH").unwrap_or_else(|_| "arm64".into());
    let swift_arch = match target_arch.as_str() {
        "aarch64" => "arm64",
        "x86_64" => "x86_64",
        other => other,
    };
    let swift_target = format!("{swift_arch}-apple-macos13.0");

    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR"));
    let obj_path = out_dir.join("AppleFoundationModelsBridge.o");
    let lib_path = out_dir.join("libkamiai_apple_fm.a");

    let status = Command::new("xcrun")
        .args([
            "swiftc",
            "-parse-as-library",
            "-O",
            "-target",
            &swift_target,
            "-sdk",
            &sdk_path,
            "-Xfrontend",
            "-disable-autolink-framework",
            "-Xfrontend",
            "FoundationModels",
            "-emit-object",
            "-o",
        ])
        .arg(&obj_path)
        .arg("swift/AppleFoundationModelsBridge.swift")
        .status()
        .expect("run xcrun swiftc");
    assert!(
        status.success(),
        "failed to compile AppleFoundationModelsBridge.swift"
    );

    let ar_status = Command::new("ar")
        .arg("rcs")
        .arg(&lib_path)
        .arg(&obj_path)
        .status()
        .expect("run ar");
    assert!(
        ar_status.success(),
        "failed to archive libkamiai_apple_fm.a"
    );

    println!("cargo::rustc-cfg=kamiai_has_apple_fm_sdk");
    println!("cargo::rustc-link-search=native={}", out_dir.display());
    println!("cargo::rustc-link-search=native={sdk_path}/usr/lib/swift");
    println!("cargo::rustc-link-lib=static=kamiai_apple_fm");
    println!("cargo::rustc-link-lib=framework=Foundation");
    println!("cargo::rustc-link-arg=-Wl,-weak_framework,FoundationModels");
    println!("cargo::rustc-link-arg=-Wl,-rpath,/usr/lib/swift");
}
