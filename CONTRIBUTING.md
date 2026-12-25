# Contributing to Postberg

Thank you for your interest in contributing to Postberg!

## Development Prerequisites

- Rust toolchain (Edition 2024, MSRV `1.98`; `stable` for builds/tests, `nightly` for `rustfmt`)
- See [README.md](README.md) for usage, [docs/](docs/) for architecture RFCs, and [AGENTS.md](AGENTS.md) for architecture boundaries, crate conventions, and anti-drift rules.
- Optional for local lint parity with CI:
  - `taplo-cli` (`taplo format --check`)
  - `hawkeye` (`hawkeye check` for Goose Community License 1.0 license headers)
  - `typos-cli` (`typos`)
  - `cargo-deny` (`cargo deny --all-features check advisories licenses bans sources`)
- Optional for live integration tests: PostgreSQL 14–17 (or Docker) and OpenSSL

## Local Quality Gates

Run these checks before opening a pull request:

```bash
hawkeye check
taplo format --check
typos
cargo +nightly fmt --all -- --check
cargo deny --all-features check advisories licenses bans sources
cargo +stable clippy --locked --workspace --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo +stable doc --locked --workspace --no-deps
cargo +1.98.0 check --locked --workspace --all-targets
cargo +stable test --locked --workspace --all-targets
cargo +stable test --locked --workspace --doc
```

## Pull Request Conventions

- Use Conventional Commits for PR titles (`feat:`, `fix:`, `docs:`, `refactor:`, `perf:`, `test:`, `ci:`, `chore:`).
- Keep changes focused and backed by unit or integration tests.
- All source files require the Goose Community License 1.0 license header (`Copyright 2026 Yu Lei <leiysky@outlook.com>`); run `hawkeye format` to apply it automatically.

## Contributor License Grant

You retain copyright in your contributions. By submitting a pull request or other contribution to this repository, you certify that you have the legal right to submit it and you grant Yu Lei (and any designated successor licensor) a perpetual, worldwide, non-exclusive, royalty-free, irrevocable, transferable, and sublicensable copyright and patent license to use, modify, reproduce, and distribute your contribution as part of Postberg under the repository's [LICENSE](LICENSE) as well as under separate commercial or open-source licenses in the future.
