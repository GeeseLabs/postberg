# AGENTS.md — Postberg Engineering Guide

**Postberg** (`https://github.com/GeeseLabs/postberg`, `Goose Community License 1.0`) is a single-binary PostgreSQL-to-Apache-Iceberg logical replication engine targeting sub-2s end-to-end latency with bounded memory/disk and crash-consistent exactly-once commits.

## Architecture & Anti-Drift Rules

- **Single-Process, Zero External Coordination**: Never introduce Kafka, Flink, or an external state database. Durable commit state lives in Iceberg snapshots plus conditional-write (`If-Match` / `If-None-Match`) `CheckpointRoot` objects; local disk (`directory` / `spool_dir`) holds only rebuildable state.
- **Converge Shared Foundations**:
  - Migrate `postberg-iceberg` onto shared `GeeseLabs/goose-iceberg` rather than expanding parallel Iceberg / S3 client code.
  - Keep error handling on `exn` and time handling on `jiff` across all crates (never add `anyhow` or `chrono`).
  - Keep local primary-key indexing and spill storage on the native WAL-less SST engine (`postberg-index`: `LsmPkIndex` and `SpillStore`); do not reintroduce generic external KV stores.
- **Bounded Resources**: Large transactions, compaction remapping, and local index maintenance must enforce hard memory/disk hysteresis caps and never OOM or starve source WAL feedback.

## Toolchain & Crate Conventions

- Edition `2024`, MSRV `1.98` (`resolver = "3"`), workspace lints enforced (`unsafe_op_in_unsafe_fn = "deny"`, `allow_attributes = "deny"`, `allow_attributes_without_reason = "deny"`, `dbg_macro = "deny"`, `disallowed_methods/types = "deny"`).
- Do not add `chrono`, `anyhow`, or new `tokio::sync::*` usages; use `jiff` and `exn`, and migrate remaining `tokio::sync::*` calls as part of dependency convergence.
- Keep `Cargo.lock` locked in CI (`--locked`).

## Engineering Standards

- **License Header**: Every `Dockerfile`, `.rs`, `.toml`, `.yml`, `.yaml`, `.py`, `.sh` file must begin with the Goose Community License 1.0 header (`Copyright 2026 Yu Lei <leiysky@outlook.com>`), enforced by `hawkeye check`.
- **Verification Gates**:
  - `hawkeye check`
  - `taplo format --check`
  - `typos`
  - `cargo +nightly fmt --all -- --check`
  - `cargo deny --all-features check advisories licenses bans sources`
  - `cargo +stable clippy --locked --workspace --all-targets -- -D warnings`
  - `RUSTDOCFLAGS="-D warnings" cargo +stable doc --locked --workspace --no-deps`
  - `cargo +1.98.0 check --locked --workspace --all-targets`
  - `cargo +stable test --locked --workspace --all-targets`
  - `cargo +stable test --locked --workspace --doc`
- **Correctness Bar**:
  - Crash-injection tests (`AfterLease`, `BeforeCatalog`, `AfterCatalog`, `AfterIndex`, local-disk wipe) must pass with zero data loss and zero duplicate commits.
  - Real-PG TLS E2E (`tests/e2e/tls.py`) and 2 GiB transaction RSS gates (`tests/e2e/release.sh --huge-only`) are mandatory CI gates.
  - Any performance-sensitive change must include before/after benchmark evidence (e.g. TPC-CH latency/throughput).
