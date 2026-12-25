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
    assert!(rendered.contains(r#"type = "iceberg""#));
    assert!(rendered.contains("uri = "));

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

#[test]
fn local_catalog_layout_direct_and_workspace() {
    for bound in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let mut cmd = Command::new(postberg_bin());
        let dest = if bound {
            fs::write(
                root.join("Goosefile.toml"),
                r#"
[catalogs.raw]
type="iceberg"
uri="s3://unused/warehouse"
[profiles.local.catalogs.raw]
uri="./lake/raw"
"#,
            )
            .unwrap();
            cmd.env("GOOSE_PROFILE", "missing")
                .env("GOOSE_WORKSPACE", "missing")
                .args(["-w", "Goosefile.toml", "demo", "--profile", "local"]);
            "workspace='missing'\ncatalog='raw'"
        } else {
            cmd.arg("demo");
            "type='iceberg'\nuri='./lake/raw'"
        };
        let cfg_dir = if bound {
            let sub = root.join("postberg");
            fs::create_dir_all(&sub).unwrap();
            sub
        } else {
            root.to_path_buf()
        };
        let cfg_arg = if bound {
            "postberg/config.toml"
        } else {
            "config.toml"
        };
        fs::write(
            cfg_dir.join("config.toml"),
            format!("[scratch]\ndirectory='work'\n[destination]\ntable='items'\n{dest}"),
        )
        .unwrap();
        let out = cmd
            .current_dir(root)
            .args(["--config", cfg_arg])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let lake = root.join("lake/raw");
        assert!(
            lake.join("_catalog/namespaces/default/_namespace.json")
                .is_file()
        );
        assert!(lake.join("_catalog/tables/default/items.json").is_file());
        assert!(lake.join("default/items/data").is_dir());
        let mut count = 0;
        for entry in fs::read_dir(lake.join("default/items/metadata")).unwrap() {
            let path = entry.unwrap().path();
            if path.to_string_lossy().ends_with(".metadata.json") {
                let meta: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
                assert_eq!(meta["properties"]["goose.managed_by"], "postberg");
                count += 1;
            }
        }
        assert!(count > 0);
        assert!(root.join("work/index").is_dir());
        assert!(!root.join("work/table").exists());
        assert!(!root.join("work/_catalog").exists());
    }
}
