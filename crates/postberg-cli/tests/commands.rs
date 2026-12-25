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

type Result<T = ()> = std::result::Result<T, exn::Exn>;

#[test]
fn demo_status_compact() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let config = dir.path().join("demo.toml");
    fs::write(&config, format!("directory = '{}'", dir.path().display()))?;
    let invoke = |name: &str| -> Result<String> {
        let out = Command::new(env!("CARGO_BIN_EXE_postberg"))
            .args([name, "--config"])
            .arg(&config)
            .output()?;
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        Ok(String::from_utf8(out.stdout)?)
    };
    assert!(invoke("demo")?.contains("9500 live rows"));
    assert!(invoke("status")?.contains("sequence=4"));
    assert!(invoke("compact")?.contains("files=1"));
    let status = invoke("status")?;
    assert!(status.contains("sequence=5") && status.contains("postberg.lsn=0/3"));
    Ok(())
}
