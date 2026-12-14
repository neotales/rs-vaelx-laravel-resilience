# Releasing

This repository ships one crate, `vaelx-laravel-resilience`. Releases build from
immutable annotated `vVERSION` tags, never from an uncommitted working tree.
The tag must match Cargo metadata's root package version and Rust MSRV `1.100`.

## Prepare and rehearse

1. On `dev`, deliberately update the package version and committed lockfile.
   Review dependency changes; there is no automatic version bump.
2. Run the local checks in `AGENTS.md` and commit the reviewed candidate. From
   that clean checkout, run `cargo publish --dry-run --locked` and inspect
   `cargo package --list --locked`.
3. Integrate the verified candidate into `dev`. Run
   `release.yml` with `workflow_dispatch` as a rehearsal. Dispatch on either a
   branch or a tag runs checks and the dry run only; it never publishes.
4. Only after approval, create an annotated `vVERSION` tag on that clean commit
   and push it. The version job checks that the tagged commit is an ancestor of
   `origin/dev`. Never delete, move or reuse a release tag.

## What the workflow proves

The check job gates publishing on action pins, offline gate fixtures, metadata,
formatting, Clippy (`--all-features` and `--no-default-features`), locked
default/minimal/all-feature tests and doctests, warning-denied documentation,
cargo-deny, cargo-audit (`--deny yanked`), and a verified locked publish dry run.

Only a tag **push** can enter `version` and `publish`. Only `publish` has
`id-token: write`; it needs successful `check` and `version` jobs. Its checkout
does not persist credentials and its pinned Rust setup disables mutable caches.
There is deliberately no GitHub environment: the crates.io trusted publisher
must match the repository, `release.yml`, and an empty environment.

From the clean tag, publishing packages with `cargo package --locked --no-verify`
and hashes the `.crate`. This hash-only packaging step does not replace the
earlier verified dry run. Before exchanging OIDC credentials, bounded HTTPS
requests query `https://index.crates.io/va/el/vaelx-laravel-resilience`.
Only one exact, non-yanked matching version and SHA-256 permits skipping upload.
A confirmed 404 or a valid index lacking the version permits one locked publish
(`cargo publish --locked --no-verify`). Empty/malformed HTTP 200, transport
errors, duplicate records, yanks or mismatched hashes fail closed. After upload,
bounded index polling must prove the same archive identity. The job summary
records package, version, commit and digest.

## Recovery

Read the failed step's logs before retrying. An upload with a lost response may
already exist: verify the registry checksum, not just the version. A retry of the
same immutable tag can skip only an exactly matching archive. Never blindly
replay an upload or claim success while the index is absent or malformed.

If the tag or source is wrong, preserve the tag and prepare a separately reviewed
new version. A digest conflict or yanked version requires investigation, not a
retag or an automatic bump. An OIDC failure requires checking the trusted
publisher configuration; do not add a long-lived token or widen permissions.

This crate already exists on crates.io. Bootstrapping a genuinely new crate is
a separate manual first-upload procedure at `0.0.0-alpha.0`, performed by the
credential-owning administrator. It is not part of this release workflow.
