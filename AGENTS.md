# Repository Guidelines

## Project Structure & Module Organization

Crates live under `crates/`: `acestream-wire` for peer-wire codecs, `acestream-tracker` for tracker access, `acestream-peer` for peer sessions, `acestream-swarm` for discovery/download/seeding, `acestream-provider` for AceStream playback over the shared contracts, `stream-core` for the network-independent provider contracts, `streaming` for shared sessions, fan-out and admission, `media` for media helpers, `net` for shared networking (guarded HTTP, the outbound proxy, DNS resolution, the User-Agent, and port mapping), `resolve` for name resolution (names, records, sources, and the chain policy), `tvbus` for the TVBus network client, `logging` for the `alog!` logging macro, `fuzz-invariants` for parser invariants and committed fuzz seeds, `engine` for the daemon, HTTP API, CLI, HLS, RTMP, and broadcasts, and `engine-ffi` for the engine as a shared library with a C interface. A network's crates start with the network's name (`acestream-*`, `tvbus`); every other crate is shared and has a plain name. A shared library crate never depends on a network's crate, and no crate is published to crates.io (`publish = false`). The libFuzzer targets live in the separate nightly workspace under `fuzz/`. Integration tests live in crate `tests/`; smaller tests sit beside modules. Fixtures are under `tests/vectors/`. User documentation is in `docs/wiki/` (published as the GitHub wiki); protocol and design docs are in `docs/protocol/` and `docs/superpowers/`; reverse-engineering helpers are under `tools/ghidra/`.

## Build, Test, and Development Commands

- `cargo test --workspace`: run the normal offline test suite.
- `cargo clippy --workspace --all-targets -- -D warnings`: run the local lint gate with warnings denied.
- `cargo fmt --all --check`: verify Rust formatting before submitting.
- `cargo run -p engine --bin outpace -- serve`: start the daemon.
- `cargo build --release -p engine --bin outpace`: build the release binary.

## Local Build Storage & Worktree Hygiene

Local disk space is a limited resource. Do not leave a full Rust build cache in every worktree: repeated Outpace builds have accumulated hundreds of GiB and caused `No space left on device` failures.

- Before a substantial build, check free space on the build filesystem (`df -h`) and the size of the cache you will use: the shared cache below (`du -sh "${XDG_CACHE_HOME:-$HOME/.cache}/outpace/cargo-target"` when it exists) or the separate target directory you chose. Below 30 GiB free, recover disposable build space first; check again before a cross-compilation or release matrix. Treat a cache above 40 GiB as a cleanup trigger, not a reason to create another cache.
- By default, share one cache across Outpace worktrees. Set it in the shell running Cargo, including validation commands; do not commit a machine-specific path:

  ```sh
  export CARGO_TARGET_DIR="${XDG_CACHE_HOME:-$HOME/.cache}/outpace/cargo-target"
  export CARGO_INCREMENTAL=0
  mkdir -p "$CARGO_TARGET_DIR"
  ```

  Do not change release optimization, debug information, or benchmark settings just to save space.
- The shared cache is safe for one worktree's builds at a time. Cargo's lock serializes builds but does not keep two worktrees apart: workspace crates have the same names and versions in every worktree, so concurrent builds from different source trees can link each other's artifacts (seen as an `unresolved import` of an item that exists in your source). Use a separate, explicitly named target directory when you build in parallel with another worktree, compare before/after binaries, validate a binary that another build could overwrite before you run it, or use tooling that requires `./target/`. Record each such directory and remove its outputs once nothing needs them. Never clean the shared cache while another agent is using it.
- Build outputs live under `$CARGO_TARGET_DIR`, so pass the actual binary path to scripts that assume `./target/`. Build through Cargo before running a cached executable; never assume a binary left by another worktree matches your source.
- Iterate with focused crate/test commands and run the workspace gates before submission. Do not repeat full builds across profiles, toolchains, features, or targets without a validation need.
- Before creating a worktree, inspect `git worktree list` and reuse a suitable task worktree when safe. At task completion, report remaining temporary caches and worktrees. Remove a worktree only after checking tracked changes, untracked and ignored files, and whether its branch or detached commits must be preserved; never force-remove or delete branches to reclaim space.
- Clean up only confirmed, untracked build outputs. A directory named `target` can contain source; check its Git tracking first. Preserve source, fixtures, captures, and unfinished work.

## Coding Style & Naming Conventions

Use the pinned Rust toolchain in `rust-toolchain.toml` and `rustfmt`. Follow Rust naming conventions: `snake_case` for modules, functions, variables, and tests; `PascalCase` for types and traits; `SCREAMING_SNAKE_CASE` for constants/env vars. Keep protocol parsing deterministic and covered by vectors where practical. Prefer focused modules that match crate boundaries.

### Logging

`logging`'s `alog!` is the only logging macro in the workspace (dependency-free by choice: no `log`, no `tracing`). Use it for **operational events** — anything read after the fact out of a log file — as `alog!("[tag] message")`, where `[tag]` names the module (`[dht]`, `[portmap]`, `[hls]`). Use plain `eprintln!` only for **user-facing output** a human reads live: the `outpace: listening on …` startup banner, `outpace play: …` CLI progress, and test-skip notices. `tools/swarmtest` is an operator-driven harness and is exempt entirely, and so is `tools/bouncecast`, a standalone test-signal generator that deliberately shares no code with Outpace. The library crates (`media`, `acestream-peer`, `resolve`, `acestream-tracker`, `acestream-wire`, `tvbus`) return errors instead of logging; keep them silent.

## Performance & Efficiency

Performance and resource efficiency are core goals of outpace, on equal footing with correctness. Regressions must not be merged, unless the maintainer explicitly accepts a measured, unavoidable cost as described below.

- A regression is any measurable loss in startup time, playback smoothness or latency, throughput, CPU use, memory use, allocations on hot paths, or binary size. A fix or feature that introduces one is not complete.
- Hot paths include peer-wire decode and encode, the peer session receive loop, piece verification and reassembly, the seed store and serving, and TS/HLS output. A change to one needs a before/after measurement in the PR, taken on the same machine with a release build.
- Use the existing tools. The bounded synthetic benchmarks are `#[ignore]` tests run in release mode, for example `cargo test --release --locked -p acestream-wire live_chunk_inspection_measurement -- --ignored --nocapture`; the others are `receive_buffer_measurement` (`acestream-peer`) and `shared_serving_measurement` (`acestream-swarm`). For a live scheduler change, also compare the simulated baseline (`simulated_scheduler_baseline` in `acestream-swarm`, see `docs/testing/scheduler-simulator.md`). Use `tools/memsoak/` for memory over real playback and `tools/abcompare/` for startup and playback against the original engine. Add a bounded benchmark when a hot path has none.
- Prefer designs that avoid per-chunk allocation and copies, unbounded buffers or queues, busy polling, and extra tasks or threads per peer. Keep every buffer, cache and channel bounded and sized deliberately.
- Do not add a dependency, feature flag or background loop without weighing its CPU, memory and binary-size cost.
- If a trade-off is unavoidable, for example a correctness or security fix that costs time, measure it, state the cost in the PR, and get explicit maintainer sign-off. Never accept a regression silently.

## Testing Guidelines

Use `#[tokio::test]` for async behavior and regular unit tests for pure parsing or scheduling logic. Keep live-network tests marked `#[ignore]` and document required environment variables, as existing tests do for `ACE_INFOHASH`, `ACE_PEER`, and `ACE_TRANSPORT_FILE`. For live validation, keep Cloudflare WARP off and pass a current public content id from the gitignored `acestream-ids.txt` registry via the environment; live infohashes rotate, so resolve them at runtime rather than recording them. Never hardcode a content id, infohash, or stream name into a test — see AceStream Identifier Hygiene below. Update `tests/vectors/` when fixing wire-format, identity, transport, or media parsing. When a change touches a parser of untrusted bytes (metadata, peer-wire frames and handshakes, peer extensions, MPEG-TS), keep its `fuzz-invariants` invariants and seeds current; `cargo test --workspace` replays the committed seeds, and `docs/testing/fuzzing.md` covers running a libFuzzer campaign.

### Live comparison workflow

- Establish whether the question concerns deployed instances or fresh local builds. Record server versions/builds, warm/cold state, existing viewers, routing, and client/server WARP states in private run notes. For an explicitly requested deployment comparison, preserve that deployment's network settings; the WARP-off baseline above applies to controlled local validation.
- Use the same current public source, simultaneous observation window, API route, player, and buffering settings. For deployed VLC playback, use `tools/abcompare/vlc_compare.py` (see its README). A local FFmpeg watchdog result does not establish how a different deployed build behaves in VLC.
- Run a bounded unattended command and inspect its final report. Do not spend agent turns polling logs, repeating runs, or expanding the matrix unless a specific unresolved question requires it. Keep raw logs/status/media private and respect identifier hygiene.
- Report observed decode progress, errors, and measurement limits. Sampled counters do not prove sub-poll smoothness, exact startup, byte identity, or live position. Shared failures or repeated payloads alone do not prove a source-wide outage. Reconcile a harness failure with a working real player before attributing it to the engine.

## Wiki Maintenance

`docs/wiki/` is the source of the GitHub wiki and must always match the behavior on `main`. `.github/workflows/wiki.yml` republishes it on every merge that touches it, replacing the wiki wholesale, so edit the files in the repo, never in the wiki web UI.

- Any change a user or operator can observe updates the affected wiki pages **in the same PR**: CLI commands or flags, `OUTPACE_*` environment variables, config keys, defaults, HTTP API routes, HLS/RTMP/broadcast behavior, seeding, NAT and port mapping, installation, Docker, and release packaging. Do not defer wiki updates to a follow-up PR.
- Before opening a PR, check which pages describe the code you touched (`grep -rn <flag-or-route> docs/wiki/`) and fix anything now wrong, including examples and troubleshooting steps. `Environment-Variables.md`, `Command-Line.md`, and `Configuration.md` are the usual pages for new knobs; add a page for a new feature and link it from `_Sidebar.md` and `Home.md`.
- Follow GitHub-wiki conventions: dashed page names and links written `[text](Page-Name)`. Run `python3 tools/wiki/check_links.py docs/wiki` after editing.
- The PR description states which wiki pages changed, or why none needed to.
- Identifier hygiene applies to the wiki too: examples use the synthetic placeholder id, never a real one.

## Commit & Pull Request Guidelines

Keep the root checkout on `main`; do feature work in separate worktrees that track topic branches, for example `git worktree add ../outpace-fix-dht -b fix/dht-correlation main`. Use conventional branch prefixes such as `feat/`, `fix/`, `docs/`, `test/`, or `chore/`, and commit subjects such as `fix(acestream-swarm): correlate dht responses`. Keep PR titles brief and concise. PR descriptions should summarize behavior, list commands run, call out network, Docker, release, or env-var impact, state the performance impact (with before/after numbers for hot-path changes, or why there is none), name the wiki pages updated, and include logs or CLI/API examples. Release tags are `vX.Y.Z`; update crate versions before tagging.

### Agent Branch Requirements

Repository branch naming overrides any tool, skill, plugin, or assistant default.

- Never use `agent/`, `worktree-`, or other automation-specific branch prefixes.
- Use exactly one of these branch prefixes: `feat/`, `fix/`, `docs/`, `test/`, or `chore/`.
- Before creating a worktree, state the proposed issue, branch name, base branch, and worktree path.
- Create issue branches from `main`, then verify the base with `git merge-base --is-ancestor main <branch>`.
- If an existing worktree or branch violates these rules, stop and report it. Do not continue publishing from it without user direction.

### Merge Readiness

Merge a PR only when it is ready. A PR is ready when all of the following hold, and not before:

- **CI succeeded.** Every check on the latest head commit has completed and passed. No check may be failing, and none may still be pending or running. A check that a workflow's own path or event filters skipped counts as passing; a cancelled one does not. Do not merge over a red or unfinished check, even if it looks unrelated or flaky: fix it, or rerun it and confirm it passes. If a rerun is what turned it green, say so in the PR and open an issue for the flake.
- **No review comment is outstanding.** Every review comment, including those from automated reviewers such as CodeRabbit, has been addressed, either by a fix pushed to the branch or by a reply explaining why no change is needed, and its thread is resolved. Wait for automated reviews to finish on the latest push before deciding; a new push can trigger new review comments that must also be handled.
- **The rest of this file is met.** The branch merges into `main` without conflicts, and the PR has its wiki pages updated, before/after numbers for any hot-path change, and a description covering everything listed under Commit & Pull Request Guidelines.

If any of this is not met, do not merge. Keep working on the PR, or report what is blocking it. Readiness does not by itself authorize a merge: merge only when the maintainer or your task asks for it.

## Security & Configuration Tips

Do not commit closed-source engine blobs, private captures, secrets, or local sandbox state. Target public, unencrypted Acestream swarms; premium/encrypted content and full closed-engine API parity are out of scope unless an issue narrows scope. Be explicit when changing exposed defaults such as `OUTPACE_BIND`, `OUTPACE_RTMP_BIND`, `OUTPACE_PEER_LISTEN`, seeding, inbound serving, or cache paths.

### AceStream Identifier Hygiene

Content ids, infohashes, and stream names must **never** appear in tracked code or documentation. This is absolute: no source, test, fixture, doc, commit message, issue, or PR may contain one, whatever the justification.

Real content ids live in exactly one place — the gitignored `acestream-ids.txt` registry at the repo root, a plain-text `cid1 = <value>` store mapping registry identifiers to values. The registry is **LLM context only**: no code, test, or harness may read it, and nothing may depend on its presence.

Refer to a stream by its **registry identifier** (`cid1`, `cid2`, …), never by value. In prose, write "resolve cid1 from the registry" rather than pasting the id. Where a 40-hex string is syntactically required — URLs, parsers, fixtures — use an obviously synthetic placeholder such as `0123456789abcdef0123456789abcdef01234567`; never a real value, and never a registry identifier where valid hex is expected.

Infohashes and stream names are **not registered at all**. They are dropped outright — they do not belong in the registry either. Infohashes are derived and rotate anyway; re-derive them at runtime from a registry content id when a live test needs one.

This is enforced mechanically. The shared `outpace-stream/actions/identifier-hygiene` action (its checker is `identifier-hygiene/check_identifiers.py` in the [outpace-stream/actions](https://github.com/outpace-stream/actions) repo) is a fail-closed gate that rejects any non-placeholder 40-hex value (a real content id or infohash) in tracked files, and hard-blocks committing `acestream-ids.txt`. It never reads the registry; legitimate non-identifier hashes are vouched for in `tools/hygiene/allowed-identifiers.txt`. It runs in CI (`.github/workflows/hygiene.yml`, pinned to `@v1`) on every push and PR. Activate the local pre-commit hook once per clone with `git config core.hooksPath .githooks`; it downloads and caches the checker version CI pins, and blocks the commit when no copy is available. Run `.githooks/pre-commit --all` to scan every tracked file locally. Stream *names* stay review-enforced: a machine denylist would have to contain the names it forbids, so no such list is committed.
