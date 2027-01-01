# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.3.2] - 2027-01-01

- Use `object_store::parse_url_opts` directly for HTTP(S) URLs. The
  work-around for apache/arrow-rs#5310 (options ignored for HTTP stores) is
  no longer needed with object_store 0.14.1; add a regression test showing
  options such as `allow_http` reach the store.
- Upgrade `thiserror` to `2.0.21` and `rand` (dev-dependency) to `0.10.3`,
  updating `bigram_counts` and `random_line` examples for the `rand` 0.10 API.
- Refresh `Cargo.lock` dependencies (`tokio` 1.55.1, `bytes` 1.12.2, `url`
  2.5.9, `anyhow` 1.0.105, `serde_json` 1.0.158, `serde` 1.0.230,
  `pin-project-lite` 0.2.19) while preserving MSRV 1.85.

## [0.3.1] - 2026-08-18

- Fix the GitHub Actions status badge in the README.

## [0.3.0] - 2026-08-18

### Breaking changes

- Use `u64` for file sizes and byte ranges so files larger than the platform's
  `usize` can be addressed correctly.

### Changed

- Upgrade `object_store` to 0.14.1 and refresh dependencies, including the
  patched `quinn-proto` release.

## [0.1.2] - 2024-03-06

Update Tokio because of <https://github.com/tokio-rs/tokio/issues/6369>.

## [0.1.1] - 2024-02-08

Add reference to [Nine Rules for Accessing Cloud Files from Your Rust Code
Practical Lessons from Upgrading Bed-Reader, a Bioinformatics Library](https://medium.com/towards-data-science/nine-rules-for-accessing-cloud-files-from-your-rust-code-d456c1e2ceb4) in *Towards Data Science*.

## [0.1.0] - 2024-02-04

1st version
