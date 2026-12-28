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

#[test]
fn doctor_resolves_cas_catalog_type_across_local_and_prod_profiles() {
    let dir = tempfile::tempdir().unwrap();
    let ws_dir = dir.path().join("workspace");
    let local_wh = ws_dir.join("local_raw");
    let data_dir = dir.path().join("data");
    let spool_dir = dir.path().join("spool");
    fs::create_dir_all(&local_wh).unwrap();
    fs::create_dir_all(&data_dir).unwrap();
    fs::create_dir_all(&spool_dir).unwrap();

    fs::write(
        ws_dir.join("Goosefile.toml"),
        r#"
version = 1

[defaults]
catalog = "lake"

[auth.lake_s3]
type = "s3"
region = "us-east-1"
endpoint = "http://127.0.0.1:9000"
url_style = "path"
access_key_id = { literal = "cas-ak" }
secret_access_key = { literal = "cas-sk" }

[catalogs.lake]
type = "cas"
uri = "./local_raw"
read_only = true

[profiles.prod.catalogs.lake]
type = "cas"
uri = "s3://company-lake/raw"
auth = "lake_s3"
read_only = true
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
database = "shop"
user = "postberg"
slot = "slot_cas"
publication = "pub_cas"
table = "orders"

[destination]
catalog = "lake"

[destination.retention]
retention_owner = "postberg"
exclusion = "inception_exclusion"
list_delete_granted = true

[scratch]
directory = "{}"
spool_dir = "{}"
"#,
            data_dir.display(),
            spool_dir.display()
        ),
    )
    .unwrap();

    // 1. Default profile resolves local `[catalogs.lake] type = "cas"` cleanly.
    let local_out = Command::new(postberg_bin())
        .args([
            &format!("--workspace={}", ws_dir.display()),
            "doctor",
            "--offline",
            "--json",
            &format!("--config={}", cfg_path.display()),
        ])
        .output()
        .unwrap();
    let local_report: Value = serde_json::from_slice(&local_out.stdout).unwrap_or_else(|err| {
        panic!(
            "failed to parse local doctor JSON ({err}); stdout={} stderr={}",
            String::from_utf8_lossy(&local_out.stdout),
            String::from_utf8_lossy(&local_out.stderr)
        )
    });
    let local_cfg = local_report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == "config")
        .expect("config check");
    assert_eq!(local_cfg["status"], "pass", "{local_report}");
    assert!(
        local_cfg["detail"]
            .as_str()
            .unwrap()
            .contains("destination=iceberg-s3"),
        "{local_cfg}"
    );

    // 2. `prod` profile overlay with `[profiles.prod.catalogs.lake] type = "cas"` resolves S3-CAS.
    let prod_out = Command::new(postberg_bin())
        .args([
            &format!("--workspace={}", ws_dir.display()),
            "--profile=prod",
            "doctor",
            "--offline",
            "--json",
            &format!("--config={}", cfg_path.display()),
        ])
        .output()
        .unwrap();
    let prod_report: Value = serde_json::from_slice(&prod_out.stdout).unwrap_or_else(|err| {
        panic!(
            "failed to parse prod doctor JSON ({err}); stdout={} stderr={}",
            String::from_utf8_lossy(&prod_out.stdout),
            String::from_utf8_lossy(&prod_out.stderr)
        )
    });
    let prod_cfg = prod_report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == "config")
        .expect("config check");
    assert_eq!(prod_cfg["status"], "pass", "{prod_report}");
    assert!(
        prod_cfg["detail"]
            .as_str()
            .unwrap()
            .contains("destination=iceberg-s3"),
        "{prod_cfg}"
    );

    // 3. Negative guard: unknown field on `[catalogs.lake] type = "cas"` fails closed.
    let bad_ws = dir.path().join("bad_workspace");
    fs::create_dir_all(&bad_ws).unwrap();
    fs::write(
        bad_ws.join("Goosefile.toml"),
        r#"
[catalogs.lake]
type = "cas"
uri = "./local_raw"
bogus_field = true
"#,
    )
    .unwrap();
    let bad_out = Command::new(postberg_bin())
        .args([
            &format!("--workspace={}", bad_ws.display()),
            "doctor",
            "--offline",
            "--json",
            &format!("--config={}", cfg_path.display()),
        ])
        .output()
        .unwrap();
    assert!(
        !bad_out.status.success(),
        "expected invalid cas catalog field to fail closed, stdout={} stderr={}",
        String::from_utf8_lossy(&bad_out.stdout),
        String::from_utf8_lossy(&bad_out.stderr)
    );
}
