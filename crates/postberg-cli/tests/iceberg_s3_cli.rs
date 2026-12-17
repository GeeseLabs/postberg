// Copyright 2026 Postberg Developers
//
// Licensed under the Elastic License 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.elastic.co/licensing/elastic-license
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
fn init_iceberg_s3_template_passes_offline_doctor_config_check() {
    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("postberg.toml");

    let out = Command::new(postberg_bin())
        .args([
            "init",
            "--target",
            "iceberg-s3",
            "--output",
            cfg_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "postberg init failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("target: iceberg-s3"), "{stdout}");
    assert!(
        stdout.contains("CREATE PUBLICATION postberg_pub"),
        "{stdout}"
    );

    let rendered = fs::read_to_string(&cfg_path).unwrap();
    assert!(rendered.contains(r#"kind = "iceberg-s3""#));
    assert!(rendered.contains("warehouse = "));

    let doctor_out = Command::new(postberg_bin())
        .args([
            "doctor",
            "--offline",
            "--json",
            "--config",
            cfg_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    let report: Value = serde_json::from_slice(&doctor_out.stdout).unwrap();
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
            .contains("destination=iceberg-s3"),
        "{config_check}"
    );
}

#[test]
fn iceberg_s3_minimal_config_auto_infers_kind_namespace_and_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("minimal.toml");
    fs::write(
        &cfg_path,
        format!(
            r#"
[source]
host = "127.0.0.1"
database = "postgres"
user = "postberg"
slot = "my_slot"
publication = "my_pub"
tables = ["orders", "events"]

[destination]
warehouse = "s3://my-bucket/lake"

[sync]
directory = "{}"
spool_dir = "{}"
"#,
            dir.path().join("data").display(),
            dir.path().join("spool").display()
        ),
    )
    .unwrap();

    let doctor_out = Command::new(postberg_bin())
        .args([
            "doctor",
            "--offline",
            "--json",
            "--config",
            cfg_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    let report: Value = serde_json::from_slice(&doctor_out.stdout).unwrap();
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
            .contains("2 table(s), destination=iceberg-s3, Iceberg v3"),
        "{config_check}"
    );
}

#[test]
fn iceberg_s3_rejects_overlapping_checkpoint_and_invalid_warehouse() {
    let dir = tempfile::tempdir().unwrap();
    for (name, toml_body, expected_err) in [
        (
            "bad_warehouse.toml",
            r#"
[source]
host = "127.0.0.1"
database = "postgres"
user = "postberg"
slot = "s"
publication = "p"
table = "items"

[destination]
kind = "iceberg-s3"
warehouse = "http://not-s3/bucket"

[sync]
directory = "./data"
"#,
            "s3://",
        ),
        (
            "overlap_catalog.toml",
            r#"
[source]
host = "127.0.0.1"
database = "postgres"
user = "postberg"
slot = "s"
publication = "p"
table = "items"

[destination]
kind = "iceberg-s3"
warehouse = "s3://bucket/wh"
checkpoint_location = "s3://bucket/wh/_catalog/cp"

[sync]
directory = "./data"
"#,
            "must not overlap",
        ),
        (
            "overlap_ns.toml",
            r#"
[source]
host = "127.0.0.1"
database = "postgres"
user = "postberg"
slot = "s"
publication = "p"
table = "items"

[destination]
kind = "iceberg-s3"
warehouse = "s3://bucket/wh"
namespace = "analytics.prod"
checkpoint_location = "s3://bucket/wh/analytics/prod/cp"

[sync]
directory = "./data"
"#,
            "must not overlap",
        ),
        (
            "empty_bucket.toml",
            r#"
[source]
host = "127.0.0.1"
database = "postgres"
user = "postberg"
slot = "s"
publication = "p"
table = "items"

[destination]
kind = "iceberg-s3"
warehouse = "s3://"
checkpoint_location = "s3://cp-bucket/cp"

[sync]
directory = "./data"
"#,
            "valid S3 bucket name",
        ),
        (
            "empty_ns_level.toml",
            r#"
[source]
host = "127.0.0.1"
database = "postgres"
user = "postberg"
slot = "s"
publication = "p"
table = "items"

[destination]
kind = "iceberg-s3"
warehouse = "s3://bucket/wh"
namespace = "analytics..prod"

[sync]
directory = "./data"
"#,
            "invalid iceberg-s3 namespace",
        ),
        (
            "conflict_dest.toml",
            r#"
[source]
host = "127.0.0.1"
database = "postgres"
user = "postberg"
slot = "s"
publication = "p"
table = "items"

[destination]
warehouse = "s3://bucket/wh"
tables_url = "http://127.0.0.1:8181/v1/namespaces/ns/tables"

[sync]
directory = "./data"
"#,
            "conflicting [destination] fields",
        ),
    ] {
        let path = dir.path().join(name);
        fs::write(&path, toml_body).unwrap();
        let out = Command::new(postberg_bin())
            .args(["doctor", "--offline", "--config", path.to_str().unwrap()])
            .output()
            .unwrap();
        assert!(!out.status.success(), "{name} unexpectedly succeeded");
        let combined = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            combined.contains(expected_err),
            "{name}: expected '{expected_err}' in output: {combined}"
        );
    }
}
