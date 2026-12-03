use std::{env, path::PathBuf, process::Command};

#[test]
fn http_and_independently_packaged_worker() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let sdk = env::var_os("LOCAL_API_SDK_DIR")
        .map_or_else(|| root.join("../local-api-sdk"), PathBuf::from);
    let status = Command::new("python3")
        .arg(root.join("tests/e2e.py"))
        .arg(env!("CARGO_BIN_EXE_local-api"))
        .arg(sdk)
        .status()
        .expect("start Python integration harness");
    assert!(status.success(), "real HTTP/worker integration failed");
}
