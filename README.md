# XRaft

[![Version](https://img.shields.io/github/v/tag/wh0116/xraft?label=version&sort=semver)](https://github.com/wh0116/xraft/tags)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-1.75%2B-orange.svg)](https://www.rust-lang.org)
[![Dependencies](https://img.shields.io/badge/default%20deps-zero-brightgreen.svg)](#design-principles)

**A zero-dependency Raft consensus & replication engine in Rust.**

XRaft is an embeddable, independently deployable consensus layer: it provides
linearizable state-machine replication, log replication, lease reads and
membership management, and it does **not** bind you to a storage engine, a query
language, or a particular database. Use it as a library, a sidecar, or a
standalone consensus service.

> XRaft is a **consensus kernel**, not a database. It replicates *your* state
> machine; the reference KV store in `xraft-kv` is an example, not the product.

<p align="center">
  <img src="docs/architecture.svg" alt="XRaft architecture: many groups on shared workers in one process, replicated across a cluster" width="100%">
</p>

---

## Highlights

- **Zero default dependencies.** The core, WAL, transport and runtime build on
  `std` alone. TLS is opt-in (rustls) behind a feature flag; the default build
  stays dependency-free.
- **Fast Mode + Consensus Mode.** Non-conflicting writes take a fast-commit path
  anchored by the current leader; conflicts and failures fall back to plain
  Raft. Apply order is always decided by the Raft log, so the fast path never
  weakens safety.
- **Multi-group by design.** One process hosts many Raft groups on shared
  workers, with per-pair connections and group-level fault isolation — the lever
  that scales throughput past a single group.
- **Online range migration & auto split/merge.** Hot ranges split and move
  between groups with no downtime; a scheduler samples per-key load and drives
  the executor (copy → forward → handover → cutover), exactly once.
- **Read scaling.** Leader linearizable reads, ReadIndex, follower lease reads,
  and explicit bounded-stale reads.
- **Durable & crash-safe.** Segmented CRC-protected WAL with group commit and
  shared durability domains (one `fsync` covers many groups); streaming
  snapshots; crash recovery verified by fault-injection soak.
- **Correctness first.** Always-on invariant assertions, TLA+ specifications
  checked with TLC, a deterministic simulator with systematic scheduling
  exploration, and a linearizability checker. See [Verification](#verification).

## Design principles

| Principle | What it means |
|---|---|
| Correctness kernel is invariant | Every committed op is linearizable; the fast path must intersect the consensus quorum |
| Fast/slow paths separated | Non-conflicting → Fast Mode; conflict/failure → Consensus Mode; callers don't see the switch |
| Pluggable storage & transport | `LogStore` / `StateMachine` / `Transport` traits; no binding to LSM, TCP, or any database |
| Honest boundaries | One commit costs ≥ 1 RTT; under the same fault model it does not beat majority consensus — the wins are latency, leader-position decoupling, and multi-group scale |

The full design rationale, trade-offs and step-by-step implementation record live
in [`xraft.md`](xraft.md).

## Workspace layout

| Crate | Role |
|---|---|
| [`xraft-core`](crates/xraft-core) | Consensus core: deterministic Raft state machine, Fast Mode, pluggable log store / state machine, always-on invariant assertions |
| [`xraft-wal`](crates/xraft-wal) | Segmented, CRC-protected write-ahead log with group commit and shared durability domains |
| [`xraft-transport`](crates/xraft-transport) | Zero-dependency TCP transport: framed wire protocol, batching, back-pressure, version negotiation; opt-in TLS |
| [`xraft-runtime`](crates/xraft-runtime) | Threaded node driver: raft/persister/apply threads, multi-group `Server`, client handle, flow control, scheduler, migration executor, admin/frontend endpoints, metrics |
| [`xraft-kv`](crates/xraft-kv) | Example replicated KV state machine: range migration, per-key dedup, fences |
| [`xraft-testkit`](crates/xraft-testkit) | Deterministic simulator, fault injection, invariant checks, linearizability checker, storage conformance suites |
| [`xraft-cli`](crates/xraft-cli) | `xraft-node` daemon, `xraft-bench` cross-process load generator, `xraft-controller` balancer |

## Quickstart

Requires Rust **1.75+**.

```sh
git clone https://github.com/wh0116/xraft.git
cd xraft
cargo build --release
```

### Run a 3-node cluster

Each node hosts the same groups; `--peers` lists the *other* nodes.

```sh
# terminal 1
target/release/xraft-node --id=1 --listen=127.0.0.1:9001 \
  --peers=2@127.0.0.1:9002,3@127.0.0.1:9003 \
  --admin=127.0.0.1:9101 --frontend=127.0.0.1:9201 --data=./n1 --groups=8

# terminal 2
target/release/xraft-node --id=2 --listen=127.0.0.1:9002 \
  --peers=1@127.0.0.1:9001,3@127.0.0.1:9003 \
  --admin=127.0.0.1:9102 --frontend=127.0.0.1:9202 --data=./n2 --groups=8

# terminal 3
target/release/xraft-node --id=3 --listen=127.0.0.1:9003 \
  --peers=1@127.0.0.1:9001,2@127.0.0.1:9002 \
  --admin=127.0.0.1:9103 --frontend=127.0.0.1:9203 --data=./n3 --groups=8
```

Useful knobs: `--domains=K` hosts the groups in `K` shared durability domains
(one `fsync` covers many groups; `K ≈ fsync` threads), `--workers`, `--fsync`,
`--snapshot-mb`, `--election-tick`, `--heartbeat-tick`. Port `0` is allowed and
the bound addresses are printed on a `ready` line.

### Drive it with the benchmark

`xraft-bench` runs in its own process and talks to the nodes over real sockets:

```sh
target/release/xraft-bench \
  --admin=127.0.0.1:9101,127.0.0.1:9102,127.0.0.1:9103 \
  --frontends=1@127.0.0.1:9201,2@127.0.0.1:9202,3@127.0.0.1:9203 \
  --groups=8 --clients=64 --batch=32 --pipeline=8 --seconds=10
```

`--mode=open --rate=N` paces arrivals at a chosen load so latency is measured at
that load rather than at saturation.

### Embed it

```rust
use std::sync::Arc;
use xraft_core::{Config, MemLogStore, NullTransport, Transport};
use xraft_kv::{KvOp, KvStateMachine};
use xraft_runtime::{Server, ServerConfig, TransportFactory};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // A single-node, in-process group (no network needed).
    let factory: TransportFactory =
        Box::new(|_| Ok(Arc::new(NullTransport) as Arc<dyn Transport>));
    let server = Server::start(ServerConfig::default(), factory)?;
    let g = server.open_group(
        0,
        Config::new(1, vec![1]),
        KvStateMachine::new(),
        Box::new(MemLogStore::new()),
        None,
    )?;

    g.propose(KvOp::put("hello", "world"))?.wait()?;
    Ok(())
}
```

Swap `KvStateMachine` for your own `StateMachine`, and `MemLogStore`/`NullTransport`
for the file WAL and TCP transport to run a real cluster.

## Feature flags

| Feature | Crate(s) | Effect |
|---|---|---|
| `tls` | `xraft-transport`, `xraft-runtime`, `xraft-cli` | Opt-in rustls TLS for peer transport and frontend/admin endpoints. Default build stays zero-dependency |
| `migration` | `xraft-runtime` | The KV range-migration executor + scheduler (pulls in `xraft-kv`) |

```sh
cargo build --release --features xraft-cli/tls
cargo test -p xraft-runtime --features migration
```

## Verification

Correctness is treated as a first-class deliverable, not an afterthought:

- **Always-on invariant assertions** in the core (apply ≤ commit, quorum
  intersection, single leader per term, …). A violation halts the replica rather
  than serving possibly-wrong state.
- **TLA+ specifications** (`spec/`) for Raft safety, the fast-ordering layer, and
  the forget-GC safety lemma, model-checked with **TLC** on small exhaustive
  models. Each spec ships **mutation controls** (drop a guard → a counterexample
  must appear) and **reachability probes** (the checked paths must be exercised),
  because a passing spec is not necessarily checking anything.
- **Deterministic simulation** with seeded replay, fault injection (partition,
  crash, restart), systematic scheduling exploration, and a **linearizability
  checker** over client histories.
- **Storage conformance suites** and multi-seed chaos soak.

```sh
cargo test --workspace -- --test-threads=1
# TLA+ (requires Java; tla2tools.jar in .tools/)
cd spec && java -cp ../.tools/tla2tools.jar tlc2.TLC -deadlock -cleanup FastOrder
```

## Building & testing

```sh
cargo build --workspace                 # default: zero dependencies
cargo test --workspace -- --test-threads=1
cargo clippy --workspace --all-targets
cargo fmt --all --check
```

Tests are run single-threaded (`--test-threads=1`) because they bind real ports
and drive real timing.

## Project status

The consensus core, multi-group
runtime, WAL, transport, online migration and the verification layer are
implemented and tested. Some advanced items are intentionally deferred behind
scenario gates (e.g. the EPaxos-style leaderless fast path, dynamic quorums, DAG
propagation) — see the roadmap and honest-boundary sections of [`xraft.md`](xraft.md).
Released versions are tracked by [tags](https://github.com/wh0116/xraft/tags) and
[Releases](https://github.com/wh0116/xraft/releases); the version badge above
reflects the latest tag automatically.

It is a consensus engine, not a turnkey database: SQL, query planning and full
storage-engine semantics are out of scope.

Developed and maintained by **苏州炎磐科技 (Suzhou Yanpan Technology)**.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).

## Repository

<https://github.com/wh0116/xraft>