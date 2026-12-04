# Implementation reference

A Rust implementation of [Tree-Protocol Definition](../Tree-Protocol%20Definition.md). The default mode supports initialization, normal operations, dynamic joins, and non-root branch repair. An opt-in mode adds automatic root replacement and pairwise reconciliation for fixed deployments. Both modes run a deterministic signed 64-bit counter, initially zero. A mutation adds a delta with wrapping arithmetic and returns the value immediately after that mutation. A read returns the value at the answering leaf's applied state.

## Run locally

Build both binaries with a recent stable Rust toolchain (`cargo build --locked --bins`). Start one server per config entry in separate terminals, then launch a client:

```text
cargo run --locked --bin tree-server -- --config examples/local.json --id n0
cargo run --locked --bin tree-server -- --config examples/local.json --id n1
cargo run --locked --bin tree-server -- --config examples/local.json --id n2
cargo run --locked --bin tree-client -- --config examples/local.json --id demo
```

By default, each bootstrap server prints one readiness line once its socket is listening. Start sending commands after all bootstrap nodes are ready; their individual events are not a cluster-wide readiness check. Dynamically joined servers and [split-enabled deployments](#automatic-root-replacement-and-reconciliation) have separate readiness rules. The client prints readiness once its callback socket is listening. Send one JSON object per line on the client's stdin, for example:

```jsonl
{"op":"modify","seq":1,"delta":7}
{"op":"read","min_state":1,"strict":true}
```

EOF exits the client; stop the servers through their process handles or Ctrl+C. The CLI is single-flight per session and flushes one output line per input line, in order. Use distinct `--id` values for parallel clients. Retry a mutation with the same ID and sequence **and the same delta**. Do not reuse an ID and sequence for a different mutation. A client's session floor does not survive restart. In split mode, keep the same live client session: a new process does not know which history could contain an unresolved request.

## Harness interface

Run `tree-server --config <file> --id <node-id>` and `tree-client --config <file> --id <client-id> [--root <node-id|ip:port>] [--leaf <node-id>]... [--callback <ip:port>]` directly from the Cargo output directory (`.exe` on Windows). IDs are 1–64 ASCII letters, digits, `.`/`_`/`-`. `--root` seeds the presumed root (default: configured root); `--leaf` is repeatable and seeds discovery, not a permanent pin. With no leaf seeds, reads start discovery at the configured root. The callback defaults to `127.0.0.1:0`; set it to a concrete local IP reachable by the servers for multi-host/container runs. Port `0` lets the OS choose the port. A client ID is unrelated to its socket address.

Stdout is JSONL (except `--help`). Startup failures are fatal, nonzero exits reported on stderr. Command-level errors are JSON on stdout and don't exit the session. The two optional read fields default to `min_state: 0`, `strict: false`. States and mutation sequences are unsigned 64-bit integers; `delta` and `value` are signed 64-bit integers. Example lines, with the responding leaf varying by execution:

```jsonl
{"event":"ready","id":"demo","addr":"127.0.0.1:49152"}
{"event":"result","op":"modify","seq":1,"state":1,"value":7,"root":"n0","leaf":"n1"}
{"event":"result","op":"read","state":1,"value":7,"leaf":"n1"}
{"event":"error","code":"sequence_conflict","message":"sequence already used with a different delta; use a new sequence for a different command"}
```

A mutation succeeds on the first matching complete result from an active leaf. The result includes the state assigned by the root and the value at that state, not the current value. `result_timeout` means no such result arrived within the retry budget; it is **not** proof the mutation did not execute. Retry the exact command. `sequence_conflict` means the key already names a different delta; the conflicting command was not applied. `state_exhausted` means the root could not assign a state to a new mutation. Only a valid complete mutation result or successful read can raise the session's read floor; neither an acknowledgement nor a timeout changes it, and replaying an older result does not lower it. `read_timeout` means no eligible response arrived before the client exhausted its attempts.

## Topology and limits

Use the same JSON config for all processes. See [examples/local.json](../examples/local.json). Implicit layouts sort by descending `priority` (default `0`), then by ascending ID, and use a `fanout`-ary heap (`fanout` default `2`). For an explicit layout, give every node a `parent` field: `null` for the sole root and the parent node's ID otherwise. These modes are mutually exclusive; explicit edges take precedence over priority/fanout. Node addresses must be distinct concrete numeric IP:port endpoints with nonzero ports. Config accepts up to 128 nodes.

| Config field | Default | Meaning |
| --- | ---: | --- |
| `rpc_timeout_ms` | 250 | Base socket operation/short RPC deadline; routed RPCs have a budget scaled by the remaining route length. |
| `callback_wait_ms` | 500 | Callback wait per client attempt. Increase for slower or larger topologies. |
| `attempts` | 3 | Root attempts before leaf fallback, followed by up to this many fallback attempts. Reads use up to twice this many attempts. Discovery and UTD RPCs have per-edge retry limits. |
| `read_hops` | 8 | Total forwarding credits per originating leaf and attempt, divided across branches (not just path depth). |
| `read_fallback` | 2 | Maximum other leaves selected for a stale read after known up-to-date candidates. |
| `utd_spread` | 2 | Maximum additional non-UTD leaves selected per notification round. |
| `utd_notify_limit` | 8 | Total recipients for a freshness notification round. Larger candidate sets are rotated. |

## Automatic root replacement and reconciliation

To opt in, add a fresh `split_lineage` string to the common configuration and start the same server/client commands without `--join`. For example, with a new lineage for this deployment:

```json
{
  "split_lineage": "counter-deployment-2026-12-02-a",
  "fanout": 3,
  "nodes": [
    { "id": "n0", "addr": "127.0.0.1:7100", "priority": 30 },
    { "id": "n1", "addr": "127.0.0.1:7101", "priority": 20 },
    { "id": "n2", "addr": "127.0.0.1:7102", "priority": 10 },
    { "id": "n3", "addr": "127.0.0.1:7103" }
  ]
}
```

- All participants must use the same lineage, layout, priorities, addresses, and limits. An explicit layout must stay within `fanout`. Enrollment is fixed: dynamic join and ordinary branch repair are disabled in this mode. The configured root first collects the entire deployment's one-shot boot confirmations. A server prints `ready` only after enrolling and having a valid attachment in the initial view. Each process must keep its in-memory identity and protocol state. Restarting or replacing a participant within the same lineage is unsupported; a new deployment must use a new lineage.
- Use a trusted, non-Byzantine network with direct TCP reachability between enrolled peers within a healthy component and from clients to its head and leaves. Peer requests use an endpoint challenge and a pinned boot incarnation. This is not TLS or protection against malicious enrolled servers or a hostile network. `--root` and `--leaf` are discovery preferences and must name enrolled endpoints. Split-mode results use the matching request connection; the CLI still accepts `--callback` and reports its address for interface compatibility.
- After three missed same-view root probes, a root child can scout its siblings. Election uses a strict majority of the **installed root-child roster**, not of the responders (two of `n1`, `n2`, `n3` in the example). Among the reporting children that can bring their complete subtrees and verify a recoverable predecessor prefix, highest configured priority wins; ties go to the smaller ID. The winner fences the exact cohort and installs the verified prefix before serving. A surviving former root can keep serving its reachable incumbent paths. Only a completed transfer authorizes pruning; neither a timeout nor an election proves the former root died or that the successor has its unobserved tail.
- When disjoint related components can reach each other, the smaller head ID coordinates one pair; the higher-priority head becomes the target root (smaller ID on ties). The coordinator reserves both heads and every member, then seals both assignment frontiers, including retained pending work. Both heads agree on the same verified image before installation. The [total-replay score](split-root-cutover.md#4-exact-history-planner-api-and-bounds) selects the base history, not the root. That history stays first; new keys from the other side follow in their original order. Installed replicas activate top-down, and new assignments wait for every member to become active. A completed pair can merge with another component; encounter order can change the canonical operation order and the returned values.
- During divergence a leaf checks both the session's history coverage and its scalar floor. The client holds an unresolved mutation to the same key and delta until it has a result or a covered route. An inherited prefix alone only lets a pending mutation move if the successor can prove that exact key and payload belonged to it; a certified full retirement covers the whole sealed source. After catch-up no state-number translation is needed. A retry returns the canonical stored result, which can differ from the split-time result. A transport acknowledgement is never a client-facing state-number receipt.
- Limits include 128 enrolled nodes, 16 KiB frames, 8 MiB per serialized exchange body, 8,192 retained rows per history, 100,000 evidence rows per cutover collection, and bounded concurrent transfers and retained transition metadata. Limits do not authorize discarding rows. Incomplete pre-seal reservations can be canceled by their coordinator. Once sealing or takeover fencing starts, missing evidence, conflicting payloads, exceeded limits or an interrupted install can leave the transition unavailable; a temporary disconnection resumes the same decision. There is no recovery after permanent loss of required participants or history, and no persistence across restarts. See the [cutover contract](split-root-cutover.md).

## Add a server to a healthy tree

Keep the original config unchanged for all processes. Once the configured tree is running, start a new server with an unused ID and concrete listening address, for example:

```text
cargo run --locked --bin tree-server -- --config examples/local.json --id n3 --join 127.0.0.1:7103
```

- The root serializes admissions. Starting at the root, use the first node on the descent with fewer than `fanout` children. Otherwise descend to the child with the fewest total descendants (`Size`), then the lexicographically smallest ID. For explicit bootstrap layouts, existing nodes at or over `fanout` remain intact and are descent points. The runtime limit is 128 members in total. An exact duplicate admission for an already joined live server returns the existing outcome; a conflicting ID or endpoint is rejected. Reusing a stopped member's identity is not a restart procedure.
- The selected parent takes a coherent applied snapshot, including the exact retry/result records, and transfers it in bounded chunks. The joiner stages the snapshot without serving. The root commits the versioned join after the transfer is acknowledged; members pull the committed change from the root. The parent can continue ordered replication during transfer and replays entries after the snapshot cut to the new child, including entries already applied at the parent.
- The joiner emits the same `ready` JSONL event when it installs the committed attachment and its snapshot is ready to serve. Readiness does not imply the latest root state. Leaf eligibility follows installed topology, independently of siblings. The new leaf seeds freshness from its prefix, the old leaf parent if applicable, and available leaf-sibling metadata. Clients can discover new or returning leaf roles without restarting.
- Join preparation shares the root's membership reservation with repair. The joiner retries transient preparation failures within a bounded admission budget. Each retry lets the root plan against the latest committed topology; a persistently unavailable donor can still exhaust the budget.

## Non-root branch repair (default mode)

- After three missed parent heartbeats, an orphan tries its complete ancestor path, nearest first. The first responsive ancestor with a verified path to the current root coordinates the repair. The root corroborates the broken path; a timeout alone does not remove an edge. Members refresh their paths by applying the root's versioned changes in order.
- Parents also track the last received heartbeat for each installed child edge, with a grace period for a new edge. After enough silence, a parent can report a missing leaf to the root. Only a root-published change for the exact edge generation retires that leaf and frees its slot. This uses the existing heartbeat messages, not a separate liveness probe.
- The savior groups reports by the broken edge and deduplicates by the orphan's former incoming edge. A fixed 200 ms collection window and an eight-head work limit leave later reports for another round. One breadth-first search per round checks the savior's reachable subtree (up to 24 nodes, six levels below the savior). Unknown occupancy is not a vacancy. Among the plans it examines, the planner prefers more verified heads, then lower resulting maximum depth, smaller branch-depth spread, fewer moves, and less catch-up, in that order. It prefers heads earlier in the round's queue only when those criteria tie.
- A first cut requires the lowest sampled applied-state leaf (ID breaks ties) from the verified reporting components to fit the same plan as its component head. This does not elect a new authority or extend the candidate pool to unrelated branches. The cut may place a replacement in the slot it retires atomically. Continuations need no additional replacement. Unverified, oversized, or unplaceable subtrees remain pending; there is no broader search or claim of optimal placement.
- The root reserves, stages a bounded suffix from its own applied history, and rechecks before committing the old-edge retirement and all new assignments together. A receiver checks the prefix boundary and contiguous entries. Reattached nodes serve only after installing the committed generation and applying through the repair watermark; descendants retain their internal edges and catch up in order. The reservation never waits for an ACK from the failed parent. Repair stages at most 2,048 entries and 512 KiB per moved endpoint; repair defers once the membership journal reaches 512 changes.
- Repair requires the same live root and retained authoritative prefix. There is no election, crash restart, durable recovery, or promise of progress without safe slots, reachable participants, or sufficient prefix evidence. Cached views can briefly lag a cut; a stale node cannot become a second sequencer, and a receiver rejects retired generations once it installs the cut. If clients retry during disruption, they must keep the same key and payload.

## Normal-path semantics and scope (default mode)

- The root assigns state numbers internally in admission order. Each server applies its known contiguous prefix without waiting for any child ACK. It cascades known entries independently of local gaps or earlier unacknowledged sends. Each child edge tracks its own receipts and retries unacknowledged entries with backoff until acknowledged or retired. The client does not wait for all leaves. If no complete leaf result arrives, the client tries keyed lookups of applied leaf results and can resend the same request via a leaf's parent links to the current root. The exact `(client ID, sequence)` key and payload are retained for deduplication during the process lifetime. A reachable leaf with the applied record can replay the original result even if the root is unavailable. This does not recover a lost root or lost history; if no eligible leaf can return an applied result and the root is unavailable, the client times out.
- An internal read recipient replies `NotLeaf` and cascades discovery; reached leaves return `UpdateLeaf` and try the read. A nonstrict read must meet `max(min_state, session floor)`. A strict read must also match the serving leaf's **locally known** `HighestState`; it does not guarantee the globally latest value. Reads do not modify state, so multiple leaves may attempt them during discovery/retries; the client accepts one matching result. Any known leaf in the tree is eligible for freshness coordination and read forwarding. Actual siblings are tracked separately. Forwarding carries a visited path and a bounded budget; returned metadata can advance the sender's knowledge.
- TCP frames are length-prefixed JSON (4-byte unsigned big-endian length, max 16 KiB). Application harnesses should use the CLI rather than the internal wire schema. Server-to-client events use a separate callback connection. This is a trusted-network protocol: client/node IDs and callback addresses are declared, not authenticated. There is no TLS. The application contents, buffered entries and cached results live in memory, with no eviction or persistence in this baseline.
- `replica::Machine` is the deterministic application substitution seam (`apply`, `read`, `snapshot`, `restore`). `Counter` uses an eight-byte big-endian signed snapshot. Join state transfer wraps those bytes with the applied version and exact-key records, including their original results; a machine snapshot alone does not carry replication metadata.
