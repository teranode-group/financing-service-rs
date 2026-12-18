# Dependencies

Most of this crate's dependencies come from crates.io and need nothing said about them. Two do not, and they bring one invariant with them. This page covers those.

## `uls-client` and `uls-core` — the mapi-lite crates

| Crate | What it is | Source | Pin |
|---|---|---|---|
| `uls-client` | mapi-lite's typed HTTP client: `MapiClient::submit_transactions`, `fee_quote`, … | `ssh://git@github.com/teranode-group/mapi-rs.git` (**private**) | the commit tagged `v0.13.0` |
| `uls-core` | The wire types and signed-envelope code both the server and client share | same repo, **same commit** | same |

They exist for the optional mapi-lite transaction broadcaster (`src/broadcaster/mapi.rs`, configured by `[mapi_lite]`). They are compiled in whether or not that section is configured; a build without them is not offered, because a second build variant is more maintenance than the SSH requirement costs.

### Why a commit, not a tag or a version

mapi-lite is not published to crates.io. The pin names the commit tagged `v0.13.0` (CS-790), the same mapi-rs release `teranode-event-rs` pins. It moves mapi-lite from chain-gang 0.13 to 0.17, so this service raised its own `chain-gang` in the same change (CS-792); its `uls-core` signs and verifies envelopes through chain-gang's `util::ecdsa` and has no `k256` of its own. For this service the envelope signatures are byte-identical, and an envelope whose public key starts `05` no longer verifies; mapi-lite's miner-ID keys are `02`/`03`. The move before, to the commit tagged `v0.12.3` (`3f0a9c7`), on chain-gang 0.13: `v0.12.3` and the two patches before it, `v0.12.1` and `v0.12.2`, change nothing in `uls-client` or `uls-core` but test fixtures, and nothing in the wire contract. They are server-side: mapi-lite's node calls no longer stall 40 ms on a delayed ACK (CS-764), the callback sweep stays off the writer's path (CS-765), unmined transactions are found by an index (CS-763), node answers are capped (CS-768, CS-770), proofs that can't be filled stop blocking newer ones (CS-769), and its outbound TLS offers the post-quantum key exchange first (CS-774). The move before, to the commit tagged `v0.12.0`, was a minor because `uls-core`'s `DatabaseConfig` gains `checkpoint_interval_sec` (CS-752), which this service does not build; the rest is server-side: mapi-lite checkpoints its write-ahead log (CS-752), demotes stored blocks above the tip after a reorg onto a shorter branch (CS-755), and ranks its nodes' tips by chain work (CS-759). `uls-client`'s API and the wire contract are unchanged. The move before, to the commit tagged `v0.11.0` (CS-745), added for this service only that `verify_proof_callback` refuses an empty trusted list (CS-729), which this service does not call; the rest was server-side. The move before, to the untagged commit `ffb96ff` after `v0.10.0` (CS-700), was taken for CS-698: `uls-client` sends the current span's W3C `traceparent` with every request, so mapi-lite's spans join this service's trace, and `MapiClient::trace_headers` lets this service test that it does (see [The `tracing-opentelemetry` coupling](#the-tracing-opentelemetry-coupling)). `v0.10.0` added mapi-lite's `[telemetry]` table (CS-671, CS-673); `uls-core`'s `AppSettings` gains fields, which this service does not build. `uls-client`'s API only gains `trace_headers`. The move before, to the commit tagged `v0.9.0` (CS-643), on chain-gang 0.13 as before, from the repository's new home, `teranode-group/mapi-rs`, was a minor because `uls-core`'s `Metrics` gains a field, which this service does not build. What it adds is server-side: mapi-lite refuses a transaction paying less than its fee quote, where it used to send every one with `dontcheckfee`. This service prices at the quote it reads from `GET /mapi/feeQuote`, rounding each part up, so what it sends still pays. `uls-client`'s API is unchanged. The move before, to `v0.7.0` (CS-640, CS-641), was a minor because `uls-core`'s `MempoolCheckConfig` and `Metrics` each gain a field, which this service does not build. What it adds is server-side: mapi-lite counts accepted transactions left unmined and reports each one stuck past `stuck_after_blocks`, and `GET /mapi/tx` describes one as "Accepted but not mined …" while still answering `success`. `uls-client`'s API is unchanged. The move before, to `v0.6.1` (CS-637), was taken for `uls-client`'s fix with no API change: after a submit attempt that may have reached a node, a `4xx` on a retry is `ClientError::OutcomeUnknown`, not `Status`, so `may_have_been_delivered` says it may have been, and a rotated token or a gateway's `429` no longer reads as nothing sent. The move before, to `v0.6.0` (CS-624), was taken for `ReadyReport::chain`, the network mapi-lite's nodes are on, which this service checks its own `blockchain_interface.network` against; `uls-client`'s API is otherwise unchanged. The move before, to `v0.5.0` (CS-627), was taken for `uls-client`'s CS-600 work, which replaced this service's own copies: `MapiClient::broadcast` (one transaction's verdict, with the retries, the submit deadline and the resubmission of an acceptance mapi-lite could not record), the fee helpers on `FeeQuotePayload` and `FeeAmount`, `ready` with `ReadyReport`, and `submit_budget_warning`. `uls-core`'s `AppSettings` and `NodeConfig` gained fields, which this service does not build. The move before, to `v0.4.0`, was taken for `ClientError::may_have_been_delivered` (CS-501) and `MapiClient::with_trusted_miner_ids` (CS-523). It names the commit rather than the tag because a tag can be moved and a commit cannot; `Cargo.lock` would record the commit either way, but a `rev` pin also keeps `Cargo.toml` honest about it, and `sr_bchn_009_uls_client_and_uls_core_are_pinned_to_one_mapi_lite_revision` relies on that form.

`teranode-event-rs`, the other consumer, takes mapi-lite by tag, on the same chain-gang; it takes `v0.13.0` too, so both services run the same `uls-client`. The parent `uls-rs` repo's `scripts/preflight.sh` warns when a pin falls behind the mapi-lite checkout it is about to run.

### Why the `ssh://` URL form

Cargo accepts `git = "ssh://git@github.com/org/repo.git"` and not the `git@github.com:org/repo.git` shorthand. `.cargo/config.toml` sets `net.git-fetch-with-cli = true`, so cargo delegates the fetch to the system `git`, which authenticates through your ssh-agent and `~/.ssh/config` exactly as `git clone` would. Cargo's built-in fetcher has weaker SSH support, and this avoids it.

### What you need to build

* **Locally:** an SSH key with read access to `teranode-group/mapi-rs` loaded in your agent. `ssh -T git@github.com` should greet you.
* **CI (`.github/workflows/rust.yml`):** a read-only deploy key on the mapi-lite repository, stored in this repository as the `MAPI_LITE_DEPLOY_KEY` secret. The workflow fails fast with a named error if the secret is missing, then loads it with `webfactory/ssh-agent` before the first cargo command.
* **Docker (`build.sh`, `multi-build.sh`):** BuildKit with `--ssh default`, which lends your agent socket to the one `RUN --mount=type=ssh` step that fetches dependencies. The key never enters the image; the builder stage installs `git` and `openssh-client` and pre-trusts `github.com` in `known_hosts`.

## The `tracing-opentelemetry` coupling

`uls-client` puts the current span's `traceparent` on every request it sends to mapi-lite (CS-698). It finds that span through `tracing-opentelemetry`, which looks up its own layer on the subscriber **by type**. The layer this service installs (`telemetry::init`) is therefore visible to `uls-client` only when both use the same `tracing-opentelemetry` version (0.33), and with it the same `opentelemetry` (0.32). With different versions, Cargo resolves two copies, the lookup finds nothing, and no `traceparent` is sent. Nothing logs an error; the trace just stops at this service.

`broadcaster::mapi::tests::cs_700_uls_client_sees_this_services_spans` is what catches it. It traces a span through this crate's own `tracing-opentelemetry` layer and asserts that `MapiClient::trace_headers()` returns that span's `traceparent`. When you bump `tracing-opentelemetry` or `opentelemetry` here, or repin `uls-client`, move both sides together. If that test fails, the versions have drifted apart.

## The single-`chain-gang` invariant

`chain-gang` is referenced twice: directly by this crate, and transitively by `uls-core`. Cargo unifies two references into one package only when they name the **same source** and **compatible versions**. If either differs, the graph carries two `chain-gang` packages, and `Hash256` from one is not `Hash256` from the other. `uls-core` hands chain-gang types across the boundary (`ParsedTx.tx`, `compute_merkle_root(&[Hash256])`), so the failure is real: a compile error naming what looks like the same type twice, some distance from the cause.

The two ways it can split, both of which have happened to `teranode-event-rs`:

1. **By source.** A git pin and a crates.io release never unify, even at the same version number. All three repos therefore take chain-gang from **crates.io**.
2. **By version.** `chain-gang` is pre-1.0, so `0.10` and `0.11` are incompatible ranges. If this crate asks for `0.12` while the pinned mapi-lite commit still asks for `0.11`, Cargo resolves both. No `[patch]` can fix this: a patch has to satisfy the dependent's own requirement.

The same applies to `reqwest`, because `uls-client`'s error type wraps `reqwest::Error` and this crate hands `uls-client` a `reqwest::Client`. This crate's `reqwest` requirement therefore matches mapi-lite's major.minor and names no TLS backend of its own; the backend is whatever `uls-client` enables.

`src/dependency_graph.rs` asserts on `Cargo.lock` that `chain-gang` and `reqwest` each resolve to exactly one package and that `uls-client` and `uls-core` share one source, and on `Cargo.toml` that this crate does not depend on `k256` directly. A bump that breaks the invariant fails there, with an explanation, rather than downstream.

### How to bump

**chain-gang, within the range mapi-lite already asks for** (it asks for `0.17.0`, so anything `0.17.x`): raise the version in `Cargo.toml`, `cargo update -p chain-gang`, `cargo test`, commit `Cargo.lock`. Nothing about mapi-lite changes, because a patch release satisfies the requirement the pinned commit already states and Cargo unifies the two references on one package. `0.11.2` to `0.11.3` was done this way.

**chain-gang, out of that range** (`0.18` and up): move mapi-lite first. Once a mapi-lite commit on the new chain-gang exists, in one change here: repin `uls-client` and `uls-core` to that commit, raise `chain-gang` in `Cargo.toml`, run `cargo update -p chain-gang -p uls-client -p uls-core`, run `cargo test`, commit `Cargo.lock`. `0.11.6` to `0.13.0` was done this way, and so was `0.13.2` to `0.17.0` (CS-792).

**mapi-lite alone** (no chain-gang change): edit both `rev`s to the same new commit, `cargo update -p uls-client -p uls-core`, `cargo test`, commit `Cargo.lock`. Check that `teranode-event-rs` is on the same commit, or the two services will speak subtly different wire contracts to the one mapi-lite they share.

## Everything else

`chain-gang` (crates.io, exact release in `Cargo.lock`) provides the BSV primitives, wallet and the `BlockchainInterface` implementations for WhatsOnChain, UaaS and node RPC. `Cargo.lock` is committed; run `cargo update` only when upgrading on purpose.
