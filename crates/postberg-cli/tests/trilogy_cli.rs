// Copyright 2026 Yu Lei <leiysky@outlook.com>
//
// Licensed under the Goose Community License 1.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License in the LICENSE file at the
// root of this repository.
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::fs;
use std::process::Command;

use serde_json::Value;

fn postberg_bin() -> &'static str {
    env!("CARGO_BIN_EXE_postberg")
}

#[test]
fn version_flags_and_empty_goose_env_vars_work_cleanly() {
    for flag in ["--version", "-V"] {
        let out = Command::new(postberg_bin())
            .arg(flag)
            .env("GOOSE_PROFILE", "")
            .env("GOOSE_WORKSPACE", "   ")
            .env("POSTBERG_WRITER_EPOCH", "")
            .env("POSTBERG_AUTO_BUMP_EPOCH", "")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "postberg {flag} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            stdout.trim().starts_with("postberg "),
            "unexpected version output: {stdout}"
        );
    }
}

#[test]
fn doctor_supports_equals_flags_empty_profile_env_and_iceberg_rest_workspace() {
    let dir = tempfile::tempdir().unwrap();
    let ws_dir = dir.path().join("workspace");
    let data_dir = dir.path().join("data");
    let spool_dir = dir.path().join("spool");
    fs::create_dir_all(&ws_dir).unwrap();
    fs::create_dir_all(&data_dir).unwrap();
    fs::create_dir_all(&spool_dir).unwrap();

    fs::write(
        ws_dir.join("Goosefile.toml"),
        r#"
[auth.rest_tok]
type = "bearer"
token = { literal = "test-bearer" }

[catalogs.lake]
type = "iceberg_rest"
uri = "http://127.0.0.1:8181"
warehouse = "wh_main"
prefix = "v1cat"
auth = "rest_tok"
"#,
    )
    .unwrap();

    let cfg_path = dir.path().join("postberg.toml");
    fs::write(
        &cfg_path,
        format!(
            r#"
[source]
host = "127.0.0.1"
database = "app"
user = "postberg"
slot = "slot_rest"
publication = "pub_rest"
table = "orders"

[destination]
catalog = "lake"
checkpoint_location = "s3://cp-bucket/postberg/slot_rest"

[scratch]
directory = "{}"
spool_dir = "{}"
"#,
            data_dir.display(),
            spool_dir.display()
        ),
    )
    .unwrap();

    // Empty `GOOSE_PROFILE=""` MUST be ignored, and `--flag=value` syntax MUST work
    // across `--workspace=...`, `--config=...`, `--writer-epoch=...`, `--metrics-addr=off`.
    let out = Command::new(postberg_bin())
        .args([
            &format!("--workspace={}", ws_dir.display()),
            "doctor",
            "--offline",
            "--json",
            &format!("--config={}", cfg_path.display()),
            "--writer-epoch=3",
            "--metrics-addr=off",
        ])
        .env("GOOSE_PROFILE", "")
        .output()
        .unwrap();
    let report: Value = serde_json::from_slice(&out.stdout).unwrap_or_else(|err| {
        panic!(
            "failed to parse doctor JSON ({err}); stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        )
    });
    let config_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == "config")
        .expect("config check");
    assert_eq!(config_check["status"], "pass", "{report}");
    assert!(
        config_check["detail"]
            .as_str()
            .unwrap()
            .contains("destination=rest"),
        "{config_check}"
    );
}

#[test]
fn online_gc_true_without_list_delete_granted_fails_loudly_on_remote() {
    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("bad_gc.toml");
    fs::write(
        &cfg_path,
        r#"
[source]
host = "127.0.0.1"
database = "app"
user = "postberg"
slot = "s1"
publication = "p1"
table = "orders"

[destination]
type = "iceberg"
uri = "s3://warehouse/lake"

[scratch]
directory = "./work"
spool_dir = "./spool"

[advanced]
online_gc = true
"#,
    )
    .unwrap();

    let out = Command::new(postberg_bin())
        .args(["status", &format!("--config={}", cfg_path.display())])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("list_delete_granted"),
        "expected remediation mentioning list_delete_granted, got: {stderr}"
    );
}
