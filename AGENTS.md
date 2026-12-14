# Repository checks

One root crate, `vaelx-laravel-resilience`; integration branch `dev`. Pin Rust
`1.100.0` and MSRV `1.100`. Use VaelJS `v0.0.0-alpha.15` for automation,
synchronous `node:fs`, and environment variables rather than trailing script
arguments. Do not restore mutable build caches in the OIDC publish job.

For local checks:

```sh
export TMPDIR=/home/dev/work/tmp/vaelx CARGO_BUILD_JOBS=2
vjs .github/scripts/check-action-pins.vts
vjs .github/scripts/test-release-gates.vts
vjs .github/scripts/check-msrv.vts
# Set TAG to v plus the candidate's actual version:
TAG=v0.0.0-alpha.2 vjs .github/scripts/check-release-tag.vts
cargo fmt --all -- --check
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo clippy --locked --all-targets --no-default-features -- -D warnings
cargo test --locked --all-targets --no-default-features
cargo test --locked --all-targets
cargo test --locked --all-targets --all-features
cargo test --locked --doc --no-default-features
cargo test --locked --doc
cargo test --locked --doc --all-features
RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-default-features --no-deps
RUSTDOCFLAGS="-D warnings" cargo doc --locked --all-features --no-deps
cargo deny --offline --locked check
cargo audit --deny yanked
cargo publish --dry-run --locked
```

The gate fixtures are offline and never upload. They must also work with TMPDIR
unset. CI keeps Linux/macOS/Windows coverage; VaelJS setup is Linux-only.
See `RELEASE.md` for rehearsal, immutable annotated tags, lineage checks and
sparse-index archive provenance. Never push, tag or publish without approval.
