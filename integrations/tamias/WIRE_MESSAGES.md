# TreeReplication wire messages for Tamias

This is a reference for **observing and classifying legitimate traffic** from the shipped processes. Drive automated workloads through the CLI in [PROCESS_MESSAGES.md](PROCESS_MESSAGES.md), not through these internal TCP messages. This is not a stable RPC API, a third-party adapter contract, or a list of messages to inject. Examples below are decoded JSON only.

[Default lane](#default-lane) · [Split lane](#split-lane-split_lineage) · [Decoded examples](#read-only-json-examples-decoded-not-frames) · [Exclusions and coverage](#exclusions-and-coverage-audit)

**Source pin:** the candidate approved on `t_ebc20648` (source-manifest SHA-256 `4fbe62356024a2fafd6de776815cbb0aa1606d99e9e9fa79910c389a0d093b8a`), crate `tree-replication` **0.1.0**, Rust edition 2024 ([`Cargo.toml:1–9`](../../Cargo.toml#L1-L9)); locked Serde 1.0.229, serde_json 1.0.154 and Tokio 1.54.1 ([`Cargo.lock:64–105,128–140`](../../Cargo.lock#L64-L105), [Tokio](../../Cargo.lock#L128-L140)). Neither transport negotiates a wire version. Without `split_lineage` (also when null), the processes use the default single-root lane, including dynamic join and non-root repair. With a non-null valid `split_lineage`, they use the separate split lane, with a trusted, fixed enrollment and memory-retained Counter history; no dynamic join, default repair RPCs, or legacy result callbacks in that lane. A client process may still bind a local callback listener at startup; the split session does not use it for protocol results. No restart, permanent-loss recovery or arbitrary application is implied. See [`src/topology.rs:47–75,237–243`](../../src/topology.rs#L47-L75), [mode predicate](../../src/topology.rs#L237-L243), [`src/bin/tree-server.rs:8–30`](../../src/bin/tree-server.rs#L8-L30), [`src/client.rs:58–117`](../../src/client.rs#L58-L117), and [`src/split.rs:93–158`](../../src/split.rs#L93-L158).

## Reading the tables

- `{field: Type, …}` denotes a JSON object (field names are literal); `(A, B)` denotes a fixed-length JSON array with ordered positions; `Vec<T>` denotes a JSON array; `Opt<T>` denotes Rust `Option<T>`. In named objects all listed fields are emitted, including `null` for absent options. Non-option fields are required; an option-valued named field can also be omitted on decode. In positional tuples the option occupies its slot: `null` or the value. `Box<T>` has the same wire shape as `T`. `str` is a JSON string and `bool` is a JSON boolean.
- Integer fields are JSON numbers, not decimal strings: `u8` = 0–255; `u32` = 0–4,294,967,295; `u64`/`State` = 0–18,446,744,073,709,551,615; `u128` = 0–2¹²⁸−1; `i64` = −2⁶³–2⁶³−1. `usize` is unsigned and target-width (0–2⁶⁴−1 on the approved x86-64 build, 0–2³²−1 on a 32-bit target). Retain exact integers rather than converting watermarks, sequence numbers, scores or boot IDs to floating point. These are type ranges, not permission to use all values in a given state. Application state starts at 0, log entries start at 1, and the shipped Counter adds signed deltas with wrapping `i64` arithmetic ([`src/protocol.rs:4–25`](../../src/protocol.rs#L4-L25), [`src/replica.rs:21–44,98–119`](../../src/replica.rs#L21-L44), [assignment](../../src/replica.rs#L98-L119)).
- `Addr` is the human-readable Serde `SocketAddr` string, e.g. `127.0.0.1:7001` or `[::1]:7001`, not a hostname or `{ip, port}` object. A port is unsigned 16-bit; operational endpoints exclude port 0, unspecified IPs and multicast. Validated string IDs are 1–64 ASCII letters/digits or `.`, `_`, `-`; not every `str` is an ID (e.g. error codes). Default topology IDs are strings; split transport node IDs are numeric, but both modes still use a string client ID inside `Key`. See [`src/topology.rs:96–115,136–164`](../../src/topology.rs#L96-L115), [node checks](../../src/topology.rs#L136-L164), and [`src/server.rs:738–740`](../../src/server.rs#L738-L740).

## Default lane

### Connection and encoding

A normal TCP exchange is one framed `Request` and one framed `Reply` on the same connection. An `Event` travels on a **separate** server-to-client TCP connection to the request's callback address; it is a one-frame notification without a protocol reply. Match results by context and key, not by adjacency to an ACK: a callback and the original reply can race. Membership transfer is the multi-frame exception described below. No newline delimiter: each control/notification frame is a **4-byte big-endian `u32` JSON byte length**, then exactly that many UTF-8 JSON bytes. The length excludes the prefix; accepted lengths are **1–16,384 bytes**. Decode or transport failure may end a connection without a `Reply::Error`. See [`src/wire.rs:9–80`](../../src/wire.rs#L9-L80), [`src/server.rs:178–262,555–559`](../../src/server.rs#L178-L262), [callback send](../../src/server.rs#L555-L559), and [`src/client.rs:168–196,382–398`](../../src/client.rs#L168-L196), [callback receive](../../src/client.rs#L382-L398).

`Request`, `Reply` and `Event` are **internally tagged**: `{"type":"snake_case_tag", …fields}`. For a unit variant, the object has only `type`. The `type` name alone does not classify direction (e.g. `modify_result` exists in both `Reply` and `Event`). Nested `Change` instead uses external tagging with PascalCase keys; transfer chunks are a third, externally tagged **snake_case** case.

### Default requests

Fields below follow the on-wire names and types in [`src/protocol.rs:77–185`](../../src/protocol.rs#L77-L185). The last column describes normal routing/response, not a guarantee; valid variants may still be rejected with `error`. Handler paths: [`src/server.rs:178–445`](../../src/server.rs#L178-L445), [`src/server/membership.rs:77–310,415–457`](../../src/server/membership.rs#L77-L310), [leaf lookup](../../src/server/membership.rs#L415-L457), and [`src/server/repair.rs:93–265,343–623`](../../src/server/repair.rs#L93-L265), [repair commit/transfer](../../src/server/repair.rs#L343-L623).

| `type` | Fields besides `type` | Normal direction / reply |
|---|---|---|
| `modify` | `key: Key, delta: i64, callback: Addr, hops: usize` | Client → root, or leaf fallback; `ack` for assignment/known matching key, not completion. |
| `relay_modify` | `edge: Edge, key: Key, delta: i64, callback: Addr, hops: usize` | Child → parent en route to root; relays admission reply. |
| `replicate` | `from: str, generation: usize, entry: Entry, callback: Addr` | Parent → child; `ack` for buffering, not leaf application. |
| `fetch_applied_result` | `key: Key, delta: i64` | Client → leaf; retained `modify_result` or `not_leaf`/`error`. |
| `read` | `read: Read` | Client → leaf or fallback node; `ack` or `not_leaf`; dispatch can continue even on `not_leaf`. |
| `leaf_notify` | `from: str, generation: usize, read: Read` | Parent → child during read discovery; `ack`, then dispatch. |
| `forward_read` | `version: usize, read: Read, visited: Vec<str>, budget: usize` | Leaf → peer leaf; `read_status`, with the read value sent separately to the callback. |
| `utd_notification` | `version: usize, from: str, state: State` | Leaf → peer leaf; `utd_status` with receiver freshness metadata. |
| `join` | `id: str, addr: Addr` | Joining node → root; `ack` after admission or for a recorded matching join. |
| `attach_join` | `from: str, attempt: u64, plan: JoinPlan` | Root → selected donor/parent; `join_attached` after donor has staged the image at the joiner. |
| `install_join` | `from: str, attempt: u64, cut: JoinCut` | Donor → joiner; transfer preamble, then `JoinImage`; `ack` for staging. |
| `next_change` | `version: usize` | Non-root → root; `membership_change` at that zero-based log index, or `ack` if none. |
| `heartbeat` | `from: str, generation: usize` | Child → parent on current edge; `ack` if healthy/current. A valid heartbeat also refreshes the parent's timestamp for that edge. |
| `report_missing_leaf` | `edge: Edge, version: usize` | Parent → root after missed heartbeats; `ack` for committed/matching retirement of the exact leaf edge. `version` is the proposed next membership version. |
| `inspect` | `id: str, version: usize` | Repair participant → sampled node (`id` is target); `inspected` applied watermark. |
| `locate_repair` | `old: Edge, savior: str` | Savior → root; `repair_located` verified broken edge. |
| `report_orphan` | `old: Edge, broken: Edge` | Orphan/subtree head → surviving ancestor (savior); `ack` for batch intake. |
| `propose_repair` | `from: str, cut: RepairCut, heads: Vec<Edge>, inspected: Vec<str>` | Savior → root; `ack` for committed/matching change. |
| `prepare_repair` | `from: str, cut: RepairCut` | Root → each moved child; transfer preamble, then `Suffix`; `ack` for staging. |
| `check_join_hold` | `attempt: u64, cut: JoinPlan` | Donor or joiner → root; `ack` if exact hold remains; `cut` here is a **plan**, not `JoinCut`. |
| `check_repair_hold` | `attempt: u64, cut: RepairCut` | Repair recipient → root; `ack` if exact hold remains. |
| `utd_query` | — | Join donor → child leaf; `utd_status`. |
| `leaf_at` | `version: usize` | Root → candidate leaf; `ack` if a ready leaf at that version. |
| `find_leaf` | `id: Opt<str>, turn: usize` | Client → root; `leaf_endpoint`. `null` means no specific leaf filter. |

### Default replies

[`src/protocol.rs:187–237`](../../src/protocol.rs#L187-L237). These are response frames on the request/transfer connection, not callback events.

| `type` | Fields besides `type` | Meaning |
|---|---|---|
| `ack` | — | Context-specific acceptance, staging, or readiness (or no next change); no mutation state/value. |
| `not_leaf` | `node: str` | Recipient is not a leaf for this direct read/result lookup. |
| `modify_result` | `root: str, leaf: str, entry: Entry, value: i64` | Leaf replay of the applied result for `fetch_applied_result`. |
| `read_status` | `delivered: bool, meta: Utd` | Forwarded-read delivery status and freshness; not a read value or a client receipt ACK. |
| `utd_status` | `meta: Utd` | Freshness returned by `utd_query`/`utd_notification`. |
| `join_attached` | `cut: JoinCut` | Donor confirms staged join to root. |
| `membership_change` | `change: Change` | Root's versioned join/repair log record. |
| `inspected` | `applied: State` | Sampled replica applied watermark. |
| `repair_located` | `broken: Edge` | Root confirms repair scope. |
| `leaf_endpoint` | `id: str, addr: Addr` | Root returns a confirmed endpoint. |
| `error` | `code: str` | Handler-specific rejection/status string (e.g. `not_ready`, `sequence_conflict`); not an enum or CLI error object. |

### Default callbacks

[`src/protocol.rs:239–263`](../../src/protocol.rs#L239-L263); senders in [`src/server.rs:475–514,634–679`](../../src/server.rs#L475-L514), [read callbacks](../../src/server.rs#L634-L679).

| `type` | Fields besides `type` | Meaning |
|---|---|---|
| `modify_result` | `root: str, leaf: str, entry: Entry, value: i64` | Ready leaf → client, after application; same JSON shape as the replay reply, different connection. |
| `update_leaf` | `leaf: str, key: Key` | Leaf → client, discovery hint only. |
| `read_result` | `leaf: str, key: Key, state: State, value: i64` | Leaf → client, actual read sample. |

### Default nested objects

[`src/protocol.rs:4–75`](../../src/protocol.rs#L4-L75), [`src/topology.rs:237–243,259–314,389–427`](../../src/topology.rs#L237-L243), [join/edge](../../src/topology.rs#L259-L314), [repair](../../src/topology.rs#L389-L427).

| Type | Shape / meaning |
|---|---|
| `Key` | `{client: str, seq: u64}`; client identity plus sequence number. |
| `Entry` | `{state: State, key: Key, delta: i64}`; assigned log position and Counter mutation. Shared with split lane. |
| `Read` | `{key: Key, callback: Addr, min_state: State, strict: bool}`; **both** `min_state` and `strict` are required on wire, unlike the process command. |
| `Utd` | `{highest: State, peers: Vec<str>}`; up-to-date watermark / peer hints, not a result. |
| `JoinPlan` | `{version: usize, parent: str, id: str, addr: Addr}`; next membership version and planned placement. |
| `JoinCut` | `{attempt: u64, plan: JoinPlan, applied: State}`; selected donor's snapshot cut. |
| `Edge` | `{parent: str, child: str, generation: usize}`; bootstrap generation 0, reattached edge uses its membership version. |
| `Adoption` | `{old: Edge, parent: str}`; old edge and new parent. |
| `RepairCut` | `{version: usize, attempt: u64, broken: Edge, replacement: Opt<str>, moves: Vec<Adoption>, applied: State}`; first repair cut has a replacement, later batches for that broken edge do not. A proposal has attempt 0; root assigns the staging attempt. |
| `Change` | Externally tagged variants `{"Join": JoinCut}`, `{"Repair": RepairCut}`, or `{"RetireLeaf": {"version": usize, "edge": Edge}}`. This object is the `change` field of `membership_change`, not a top-level `type`. |

### Join / repair transfer frames

`install_join` and `prepare_repair` use the same TCP connection for the typed request preamble, zero or more framed chunks, the framed end marker, then one `Reply`. The stream contains compact JSON of the selected payload, split by the sender into slices of **2,048 bytes** except possibly the last. These are bytes of the serialized JSON, not rows, text lines, or JSON objects per slice. The receiver appends nonempty chunks of at most 2,048 bytes in order and deserializes the cumulative buffer at `end`. Each chunk is itself subject to the 16,384-byte framed-JSON limit; that includes decimal encoding overhead. There is no separate total-length field, offset, or digest in this default transfer. Aggregate raw JSON caps: `JoinImage` **33,554,432 bytes** (32 MiB); `Suffix` **524,288 bytes** (512 KiB) and repair donor budget **2,048 jobs**. Transfer loops have bounded timeouts (`12 × rpc` outer on send and reassembly, with per-frame I/O limits). The transfer reply can confirm staging without authorizing use; publication arrives separately via `next_change`. See [`src/server/membership.rs:15–66,222–311,313–373,460–480`](../../src/server/membership.rs#L15-L66), [join/reassembly](../../src/server/membership.rs#L222-L311), [publication](../../src/server/membership.rs#L313-L373), [sender](../../src/server/membership.rs#L460-L480), and [`src/server/repair.rs:22–30,509–623`](../../src/server/repair.rs#L509-L623).

| Label/type | Shape |
|---|---|
| `bytes` | `Chunk<T>::Bytes(T)` → `{"bytes": [u8, …]}`; sender uses `T = &[u8]`, receiver `T = Vec<u8>`. Decimal integers 0–255, **not** base64 or hex. |
| `end` | `Chunk<T>::End` → JSON string `"end"`, not a `type` object; no payload. |
| `JoinImage` | `{prefix: Snapshot, freshness: Vec<Utd>}`; freshness can be empty. |
| `Snapshot` | `{applied: State, application: Vec<u8>, records: Vec<AppliedRecord>}`. For the shipped Counter, `application` is an array of exactly 8 bytes representing the signed two's-complement `i64` value, big-endian. Records are the complete contiguous applied prefix. |
| `AppliedRecord` | `{job: Job, result: i64}`. |
| `Job` | `{entry: Entry, callback: Addr}`; callback is delivery metadata, not part of the logical key. |
| `Suffix` | `{after: State, anchor: Opt<(Entry, i64)>, jobs: Vec<Job>}`. The anchor is the entry/result at `after` (null at 0), and jobs cover `after + 1` through `cut.applied` contiguously; the span can be empty. |

See [`src/replica.rs:21–75,186–233,250–279`](../../src/replica.rs#L21-L75), [history](../../src/replica.rs#L186-L233), [restore](../../src/replica.rs#L250-L279), and [`src/server/membership.rs:19–43`](../../src/server/membership.rs#L19-L43).

### Recognizing normal default traffic

- **Read:** a read may descend using `leaf_notify`; a discovered leaf sends `update_leaf`. If the local leaf is not sufficiently fresh, it can look sideways via `forward_read` and merge freshness metadata. A leaf serves at or above `min_state`, and for strict mode at its locally known highest state; `read_result`, not `ack`, `not_leaf`, or `read_status`, carries the value. Forwarding budget and visited length are checked against configured `read_hops` (1–32); `leaf_at`/`find_leaf` identify endpoints, not application results. See [server routing](../../src/server.rs), [client reads](../../src/client.rs#L313-L379) and [leaf lookup](../../src/client.rs#L419-L443).
- **Write:** `modify`/`relay_modify` reach the root, which assigns once per matching key/delta (`hops` is bounded by 128 and decremented on relay). `replicate` carries known entries without waiting for earlier receipts; each edge retries unacknowledged states independently. Each receiver applies only its contiguous prefix. A ready leaf can send a complete `modify_result` callback; retry may instead obtain the same stored result with `fetch_applied_result` on a leaf. Retry the same sequence **and** delta through the CLI; root or edge `ack` does not advance the client's observed floor. See [replication](../../src/server/replication.rs) and [client retries](../../src/client.rs#L120-L311).
- **Join / non-root repair:** the root publishes versioned membership changes. Join sends a full prefix with freshness; internal branch repair uses heartbeat/inspection, scoped orphan reports and a savior proposal, then stages suffixes at the moved heads. A missing leaf can be retired based on the parent's existing heartbeat observations. Members install the committed changes in order; normal replication catches peers up on new edge generations. Default repair is not root election. See [membership](../../src/server/membership.rs) and [repair](../../src/server/repair.rs).

## Split lane (`split_lineage`)

### Connection, envelope and body

All split enums here use Serde's **default external tagging**, with exact PascalCase tags. A unit is a JSON string (`"Discover"`), a one-value/newtype variant is a one-key object with a **direct** value (`{"Confirm": …}`), and a multi-value tuple variant is a one-key object with a positional array (`{"Read": […]}`). A value that is itself a tuple or vector still encodes as an array; there is no extra wrapping array just for the one-value variant. Plain structs are objects. There is no `type` or `op` discriminator. See [`src/split/transport.rs:24–63`](../../src/split/transport.rs#L24-L63), [`src/split/control.rs:128–132,319–374`](../../src/split/control.rs#L128-L132), [request/response](../../src/split/control.rs#L319-L374).

1. **Call:** one fresh TCP connection. Caller → server: framed `Incoming::Call(Header)` (`{"Call": {…}}`) using the same 4-byte big-endian length and 16,384-byte control-frame cap, then the chunk records for one JSON `Request` body. On that connection server → caller: one framed **plain `Answer` object**, then the chunk records for one JSON `Response` body. Request size and response size are declared separately; neither body is itself framed with `wire::send`. Even small bodies, including unit strings, use these chunk records. `Error` is an ordinary typed response for recognized calls; not every unsuccessful exchange yields one.
2. **Verify:** a normal separate reverse TCP exchange for a node-originated call. Receiver → enrolled caller: framed `Incoming::Verify(Header)` (`{"Verify": {…}}`), echoing the call header, with **no body records**; the caller returns one framed bare JSON boolean and closes. This checks the known peer address and matching in-flight header. It is transport correlation, **not** a legacy client callback or a signed certificate. Client-originated calls have `from: null`, skip this reverse exchange, and receive their result in-band. A call to the server's own ID through `Server::call` can be dispatched locally and may have no traffic to observe.
3. **Body records (both directions for `Call`):** two big-endian `u32`s, byte `offset` and byte `len`, followed by `len` **raw** JSON bytes. The body cap is **8,388,608 bytes** (8 MiB), nonempty, independently per direction. A client-originated request additionally cannot exceed **16,384 body bytes**. Ordinary records use contiguous offsets starting at 0 and exactly `min(16,376, size − offset)` bytes (16,376 = 16,384 − 8). End is `(offset = size, len = 0)` with no data. The receiver reassembles exactly the announced size and checks the digest of the accumulated bytes before JSON decoding. These are not the default lane's JSON `bytes`/`end` chunks. Split `Sync`, evidence, images, `Agree`, `Install`, and the `Transfer`/`Route` control responses all use this body transport; there is no additional body-length prefix or default transfer preamble. `Transfer` exchanges release evidence, not a `Snapshot` byte stream.

Sources: [`src/wire.rs:9–55`](../../src/wire.rs#L9-L55), [`src/split/transport.rs:24–26,71–118,142–242`](../../src/split/transport.rs#L24-L26), [body records](../../src/split/transport.rs#L71-L118), [call/verify/answer](../../src/split/transport.rs#L142-L242), [`src/split/server.rs:183–243,298–385`](../../src/split/server.rs#L183-L243), [bulk and local dispatch](../../src/split/server.rs#L298-L385). The server uses bounded session/receive/bulk concurrency (512 handler tasks, 256 receive permits, four bulk permits) and the link tracks at most 128 in-flight node-originated headers. This is separate from size bounds ([`src/split/server.rs:97–142,202–226,298–335`](../../src/split/server.rs#L97-L142), [receive](../../src/split/server.rs#L202-L226), [bulk output](../../src/split/server.rs#L298-L335); [`src/split/transport.rs:167–176`](../../src/split/transport.rs#L167-L176)).

| Envelope type | Wire shape / meaning |
|---|---|
| `Id` | `u8` node index in the configured directory sorted by string node ID. Actual indices are 0 through node count − 1 (at most 127). This order is distinct from election priority. |
| `Birth` | Fixed `(u64, u64)` array, used as a boot ID or link session ID. |
| `Digest`, `View` | Fixed 32-element JSON array of `u8`s. `View` aliases `Digest`; neither is text hex/base64. |
| `Peer` | `{id: Id, boot: Birth}`. |
| `Header` | `{config: Digest, from: Opt<Peer>, to: Id, recipient: Opt<Birth>, session: Birth, serial: u64, size: u32, body: Digest}`. `config` binds the directory/settings; `to` is target index; `recipient` is target boot if known (a node call without it is only admitted for `Boot`; client discovery can start unpinned). `session`/`serial` identify the exchange; `size` counts JSON body bytes; `body` is its digest. |
| `Incoming` | External newtype variants `Call(Header)` or `Verify(Header)` (framed JSON). |
| `Answer` | `{request: Digest, peer: Peer, size: u32, body: Digest}`; request-header commitment, answering peer, response body length and digest. Not an enum and not wrapped in an `Answer` key. |
| Verify reply | Bare `bool` (`true`/`false`), framed, no body. |

See [`src/split/transport.rs:24–63,151–192,196–239`](../../src/split/transport.rs#L24-L63), [binding](../../src/split/transport.rs#L151-L192), [reverse and response](../../src/split/transport.rs#L196-L239); [`src/split.rs:19–29,100–147,161–175`](../../src/split.rs#L19-L29), [directory](../../src/split.rs#L100-L147), [IDs/priority](../../src/split.rs#L161-L175); [`src/split/client.rs:74–96,110–136`](../../src/split/client.rs#L74-L96), [discovery](../../src/split/client.rs#L110-L136).

**Digest encoding and scope.** Source uses the 32 output bytes of SHA-256. Body digest hashes `tree-counter-split/1\0transfer\0` followed by the **exact body JSON bytes**. For structured commitments it hashes `tree-counter-split/1\0` + UTF-8 domain label + NUL + compact Serde JSON of the typed value, with `Answer.request` using `exchange` over the **inner `Header`**, not the `Call` wrapper. `\0` denotes a zero byte. For body identity, do not substitute pretty-printed/reordered JSON for the actual bytes being observed. The prefix is a commitment domain/version, not a separate wire field or a signature. Other observed identifiers: `config` = `genesis manifest` over `(lineage, nodes, genesis graph, fanout, settings, MAX_ROWS, MAX_PROOFS, MAX_BODY)`; nodes are `{name: str, addr: Addr, priority: i64}`; the settings tuple is `(rpc.as_millis(): u128, callback_wait.as_millis(): u128, attempts: usize, read_hops: usize, utd_spread: usize, utd_notify_limit: usize, read_fallback: usize)`. The boot manifest is `boot enrollment` over `(config, boots)`; genesis `view` is `genesis authority` over that manifest digest, elected view is `elected authority` over `Election`, and merged view is `merged authority` over `Pair`. The `checkpoint`, `cutover decision`, `qualification evidence` and `fenced evidence` domains bind `Image`, `Decision`, and the respective `Evidence` records. See [`src/split/digest.rs:3–17,72–76`](../../src/split/digest.rs#L3-L17), [`src/split.rs:78–83,124–147,207–220`](../../src/split.rs#L78-L83), [config](../../src/split.rs#L124-L147), [genesis](../../src/split.rs#L207-L220), [`src/split/control.rs:55–57,123–125,184–187,282–289`](../../src/split/control.rs#L55-L57), [pair](../../src/split/control.rs#L123-L125), [decision](../../src/split/control.rs#L184-L187), [enrollment](../../src/split/control.rs#L282-L289), [`src/split/history.rs:35–44`](../../src/split/history.rs#L35-L44), and [`src/split/server/coordinator.rs:184–204,554–570`](../../src/split/server/coordinator.rs#L184-L204), [fenced evidence](../../src/split/server/coordinator.rs#L554-L570).

### Split request bodies

Each argument list gives exact positional order and type. Names next to types are **descriptions**, not JSON object keys. For a unit variant the request is just the quoted tag. Legitimate client traffic comprises only `Discover`, `Prove`, `Modify`, `Fetch`, `Read`; all other rows are for enrolled node-originated calls. Read with the [`Request` declaration](../../src/split/control.rs#L319-L356), [node handlers](../../src/split/server.rs#L388-L602), [client handlers](../../src/split/server.rs#L604-L685) and [coordinator](../../src/split/server/coordinator.rs#L127-L353).

| Tag | Payload or tuple slots (in order) | Normal direction / response |
|---|---|---|
| `Boot` | — | Node → enrolled peer to learn/pin process birth; `Boot` (the peer is in `Answer`). |
| `Confirm` | `boots: Vec<Birth>` | Genesis root → enrolled nodes; `Ack` for independently matching boot roster. |
| `Genesis` | `manifest: Digest` | Enrolled member → genesis root; `Genesis` returns matching roster. |
| `Status` | — | Pair-discovering head → enrolled peer; `Route` from an opened head. |
| `Own` | `plan: Plan` | Pair coordinator → source member; `Ack` if exact source is still owned. |
| `Transfer` | `view: View` | Residual root → enrolled peer; `Transfer` if election release evidence exists for the prior view. |
| `Sync` | `scope: Scope, after: State` | Child → current parent; `Sync` returns up to 16 applied entries following `after` and a known tip. |
| `Scout` | `scope: Scope` | Election initiator → old root-child voters; `Ack` from qualifying suspicion reports. |
| `Inspect` | `scope: Scope` | Voter → candidate subtree member; `Evidence`. |
| `Anchor` | `scope: Scope` | Serializable and handled, but the shipped election caller dispatches it to itself, so it does not normally appear on the connection. `FrozenAnchor` can return the `Anchor` response over TCP. |
| `Prepare` | `scope: Scope, ballot: Ballot` | Initiator → reporting voters; `Promise`. |
| `AcceptedValue` | `scope: Scope, ballot: Ballot, view: Digest` | Initiator → prior accepting voter; `Value` matching carried acceptance. |
| `Accept` | `ballot: Ballot, value: Election, promises: Vec<Promise>` | Initiator → voter; `Ack` records acceptance, not activation. |
| `Nominate` | `cert: Certificate` | Initiator → elected head; `Ack` records nomination. |
| `Path` | `graph: Graph, at: Id` | Member → proposed adjacent member (`at` is recipient); `Ack` for a valid path probe. |
| `CheckPaths` | `graph: Graph` | Coordinator → member; member checks proposed adjacent paths, then `Ack`. |
| `Reserve` | `plan: Plan` | Pair coordinator → heads/members; `Ack` for exclusive participation in a `Pair`. |
| `Cancel` | `plan: Plan` | Pair coordinator → participants; `Ack` for cancellation before fencing (`Pair` only). |
| `Fence` | `plan: Plan` | Election or pair coordinator → participants; `Ack` closes old work (old pair heads latch assignment frontiers). |
| `Fenced` | `view: View` | Coordinator → frozen member; `Evidence` from its retained applied/pending rows. |
| `PreSeal` | `view: View` | Pair coordinator → each reserved, not-yet-frozen head; `Evidence` for preflight. |
| `FrozenAnchor` | `view: View` | Coordinator → frozen donor; `Anchor`. |
| `Agree` | `view: View, proposal: Proposal` | Pair coordinator → both old heads; `Ack` only for the checked decision/materialization. |
| `Install` | `view: View, decision: Decision, image: Image` | Coordinator → target members; `Ack` of verified installation, not opening. |
| `Activate` | `view: View, decision_id: Digest` | Coordinator → target members in parent-first order; `Ack`. |
| `ActiveParent` | `view: View, decision_id: Digest` | Activating child → target parent; `Ack` proves matching active parent. |
| `Open` | `view: View, decision_id: Digest` | Coordinator → active target members, target root last; `Ack`. |
| `Release` | `cert: Certificate, decision: Decision` | Elected coordinator → installed cohort; `Ack` records election transfer for residual discovery. |
| `Prune` | `cert: Certificate, decision: Decision` | Surviving former root → residual members; `Ack` removes released members in the old view's next revision. |
| `Discover` | — | Client → enrolled endpoint; `Route` from an opened head. |
| `ResultPath` | `scope: Scope` | Root → candidate leaf before client admission; `Ack` for a current ready leaf. |
| `Prove` | `scope: Scope, prior: View, floor: State, pending: Opt<(Key, i64)>` | Client → current root; `Ack` proves required coverage and, when necessary, pending-key safety for switching views. |
| `Modify` | `scope: Scope, key: Key, delta: i64` | Client → opened current root; `Ack` for admission/dedup, not completion. |
| `Fetch` | `scope: Scope, key: Key, delta: i64, observed: Opt<(View, State)>` | Client → current leaf; `Result` from applied history. |
| `Read` | `scope: Scope, floor: State, strict: bool, observed: Opt<(View, State)>` | Client → current leaf; `Read` if sufficiently fresh and covered. |

### Split response bodies

These are not the same as the framed `Answer`. Compare [`src/split/control.rs:358–383`](../../src/split/control.rs#L358-L383), [`src/split/server.rs:388–685`](../../src/split/server.rs#L388-L685).

| Tag | Payload or tuple slots (in order) | Meaning |
|---|---|---|
| `Error` | `code: str` | Handler-specific status string, encoded as `{"Error":"…"}`; not a CLI error object. |
| `Ack` | — | Context-specific acknowledgment, no result state/value. |
| `Boot` | — | Bootstrap response; answering boot is carried by `Answer.peer`. |
| `Genesis` | `boots: Vec<Birth>` | Verified enrollment roster in `Id` order. |
| `Route` | `route: Discovery` | Opened authority/graph and its enrollment/publication proofs. |
| `Transfer` | `cert: Certificate, decision: Decision` | Completed election release evidence for pruning the old view. |
| `Sync` | `scope: Scope, tip: State, entries: Vec<Entry>` | Edge-scoped pull result: contiguous applied suffix up to 16 entries, possibly empty; tip can be ahead of the returned entries. |
| `Evidence` | `evidence: Evidence` | Member's scoped reconstruction evidence (`Inspect`, `PreSeal`, `Fenced`). |
| `Anchor` | `image: Image` | Source's installed anchor image (`Anchor`, `FrozenAnchor`). |
| `Promise` | `promise: Promise` | Voter's promise, with prior accepted ballot/view if present. |
| `Value` | `value: Election` | Previously accepted election value. |
| `Result` | `scope: Scope, entry: Entry, value: i64` | Complete applied mutation result from a leaf. Root/leaf names are not body fields. |
| `Read` | `scope: Scope, state: State, value: i64` | Complete leaf sample. Not a read status ACK or a callback. |

### Split nested types

Definitions: [`src/split.rs:19–29,196–255`](../../src/split.rs#L19-L29), [authority](../../src/split.rs#L196-L255); [`src/split/control.rs:11–19,60–94,128–132,174–182,267–317`](../../src/split/control.rs#L11-L19), [vote/pair](../../src/split/control.rs#L60-L94), [plan](../../src/split/control.rs#L128-L132), [decision](../../src/split/control.rs#L174-L182), [publication/proposal](../../src/split/control.rs#L267-L317); [`src/split/history.rs:16–65,270–276`](../../src/split/history.rs#L16-L65), [coverage](../../src/split/history.rs#L270-L276). `Key`, `Entry`, and `State` retain their default-lane definitions.

| Type | Shape / meaning |
|---|---|
| `Scope` | `{view: View, revision: u64}`; revision starts at 0 for an authority and goes to 1 on supported residual pruning. Not the default lane's membership log version. |
| `Graph` | Newtype `Vec<(Id, Opt<Id>)>` → array of `[node, parent_or_null]` pairs; sorted by numeric node ID, exactly one null parent at the root. No `edges` or `members` wrapper. |
| `Head` | `{scope: Scope, generation: u64, installed: Graph, graph: Graph, anchor: (State, Digest), coverage: Coverage, exact_predecessor: Opt<View>}`; installed roster/topology vs current graph (may be pruned), anchor `[through, checkpoint_digest]`. |
| `Coverage` | `Vec<(View, Covered)>` → sorted array of `[view, proof]` pairs, not a map keyed by hex strings. |
| `Covered` | `{through: State, retired: Opt<State>}`; covered prefix and optional full retired frontier. |
| `Ballot` | Tuple struct `(u64, Id)` → `[counter, proposer]`; effective election ballot counter is positive. |
| `Election` | `{old: Head, qualified: Vec<(Id, Vec<(Id, State, Digest)>)>, graph: Graph}`; qualified root-child heads with per-member `[member, frontier, evidence_digest]` triples, and elected topology. |
| `Promise` | `{voter: Id, ballot: Ballot, accepted: Opt<(Ballot, Digest)>}`; accepted pair is `[ballot, elected_view]`. |
| `Certificate` | `{value: Election, ballot: Ballot, accepted: Vec<Id>}`; accepted voter IDs, sorted/unique in a checked certificate. |
| `Pair` | `{a: Head, b: Head, attempt: u64, graph: Graph}`; distinct authorities with disjoint current member sets; `a.root < b.root`, positive attempt. |
| `Plan` | External newtype variants: `Election(Certificate)` → `{"Election": …}`; `Pair(Pair)` → `{"Pair": …}`. Not a standalone request. |
| `Decision` | `{target: Head, cuts: Vec<(Scope, State, Digest)>, evidence: Vec<(Id, Digest)>, prefix: State, base: Id, scores: (u128, u128)}`; cut triples are `[source_scope, sealed_frontier, source_image_digest]` (one election cut or pair `[a, b]` order); evidence pairs are `[member, fenced_evidence_digest]`. `prefix` is retained/shared prefix length; `base` is the materialization base, not authority. Scores are `[a_score, b_score]` (`[0, 0]` for election). |
| `Publication` | `{plan: Plan, decision: Decision}`. |
| `Discovery` | `{head: Head, manifest: Digest, boots: Vec<Birth>, publication: Opt<Publication>, residual: Opt<(Certificate, Decision)>}`. Boxing in Rust does not add a wrapper. `residual` is an optional election proof pair for the pruned former authority. |
| `Proposal` | `{decision: Decision, inputs: Vec<Image>, target: Image}`; `Agree` carries both ordered input images for a pair plus the canonical target. `Install` carries only the decision and target image, not this proposal. |
| `Evidence` | `{scope: Scope, applied: State, value: i64, assigned: Opt<State>, rows: Vec<Row>}`; `assigned` is present as a value for head evidence; non-head emits null. Can include pending rows after the applied prefix. |
| `Row` | `{entry: Entry, origin: View, result: Opt<i64>}`; origin qualifies history across views; result is null for pending evidence, a number for applied/reconstructed rows. |
| `Image` | Newtype `Vec<Row>` → plain row array, contiguous from state 1, all results present as numbers. This is **not** the default `Snapshot`: no separate `application` byte array, callback address, or record wrapper. Split rebuilds the local Counter snapshot from semantic rows (`NO_CALLBACK` is internal). |

Live limits include **8,192** rows per retained image/authority frontier, **256** coverage proofs, and **100,000** summed evidence rows during seal collection; the byte cap applies independently (the coordinator also checks the serialized `Agree` candidate size before proceeding). A valid graph fits the enrolled topology/fanout. See [`src/split.rs:64–75,225–255`](../../src/split.rs#L64-L75), [head checks](../../src/split.rs#L225-L255), [`src/split/history.rs:16–17,106–197,278–294`](../../src/split/history.rs#L16-L17), [verification](../../src/split/history.rs#L106-L197), [proof limit](../../src/split/history.rs#L278-L294), [`src/split/server/coordinator.rs:1–3,527–599`](../../src/split/server/coordinator.rs#L527-L599), [`src/split/server.rs:635–683,886–948`](../../src/split/server.rs#L635-L683), [sync validation](../../src/split/server.rs#L886-L948), and [`src/replica.rs:282–315`](../../src/replica.rs#L282-L315).

### Recognizing normal split traffic

- **Bootstrap, replication and reads:** `Boot`/`Confirm`/`Genesis` establish the enrolled boot roster. `Sync` is child pull, with matching scope/edge and a recheck after I/O; empty `entries` can be an ordinary refresh. The client uses `Discover`/`Route` and, for a view switch, coverage and `Prove`. `Read` requires a ready scoped leaf and the requested floor; strict reads also require the leaf's locally known highest state. Observed `(view, floor)` is a separate history requirement. There is no default leaf-discovery callback or UTD message in split mode. [`src/split/server.rs:604–685,839–948`](../../src/split/server.rs#L604-L685), [bootstrap/sync](../../src/split/server.rs#L839-L948); [`src/split/client.rs:98–179,278–309`](../../src/split/client.rs#L98-L179), [read](../../src/split/client.rs#L278-L309).
- **Writes/results:** an opened root checks for a ready result path (possibly `ResultPath` to a leaf), then handles `Modify` and returns `Ack`. Client `Fetch` queries active leaves for scoped `Result`; only complete matching `Result` or `Read` advances the client floor. A single-node tree's root can also be its leaf. A pending mutation is retried with the same key/delta; on route change, a retained pending-key proof or full retirement can be necessary in addition to the scalar floor. [`src/split/server.rs:254–267,613–683,787–815`](../../src/split/server.rs#L254-L267), [application handlers](../../src/split/server.rs#L613-L683), [result paths](../../src/split/server.rs#L787-L815); [`src/split/client.rs:138–176,199–275`](../../src/split/client.rs#L138-L176), [write/retry](../../src/split/client.rs#L199-L275).
- **Automatic election:** repeated unsuccessful root-parent sync triggers suspicion in a root child; `Scout`, `Prepare`/`Promise`, optional `AcceptedValue`/`Value`, `Inspect`/`Evidence` and anchor checks, then `Accept` and `Nominate` identify a priority successor with reconstructible evidence. The denominator is the installed root-child roster, not just respondents. The winner fences the qualified cohort, reconstructs history, installs, records `Release`, then activates/opens. `Transfer`/`Prune` supports certified residual pruning if the former root still serves; a timeout is not proof that it died. [`src/split.rs:243–255`](../../src/split.rs#L243-L255); [`src/split/server/coordinator.rs:47–104,127–266,365–525`](../../src/split/server/coordinator.rs#L47-L104), [election](../../src/split/server/coordinator.rs#L127-L266), [cutover](../../src/split/server/coordinator.rs#L365-L525).
- **Repeatable pairwise merge:** heads discover via `Status`/`Route`, then validate ownership, reserve both cohorts, check paths and preflight with `PreSeal`. `Cancel` is pre-fence only. `Fence`, `Fenced` and `FrozenAnchor` bound both input histories; `Agree` checks the same canonical decision at both old heads. The coordinator (lower numeric input-root ID) installs, activates parent-first with active-parent checks, then opens the target root last. The target root is chosen by priority (descending, then ascending ID); this is independent of the Counter replay base. Base selection uses the two total-replay scores, then lexical root ID on ties; materialization is base-first with matching-key dedup and conflicts rejected. A merged head can later enter another **pair**, not a multi-input merge. `BeginSeal`, commit, and completion are local phase transitions: do not expect extra wire tags with those names. [`src/split/control.rs:96–125,147–151`](../../src/split/control.rs#L96-L125), [coordinator identity](../../src/split/control.rs#L147-L151); [`src/split/server/coordinator.rs:27–108,269–362,402–599`](../../src/split/server/coordinator.rs#L27-L108), [preflight](../../src/split/server/coordinator.rs#L269-L362), [seal/activation](../../src/split/server/coordinator.rs#L402-L599); [`src/split/history.rs:208–267`](../../src/split/history.rs#L208-L267); [`src/replica/split_root.rs:44–132`](../../src/replica/split_root.rs#L44-L132).

## Read-only JSON examples (decoded, not frames)

Default application read at floor 0, with its corresponding leaf callback shape (each block is a **separate** message; values illustrate a fresh leaf):

```json
{"type":"read","read":{"key":{"client":"observer","seq":1},"callback":"127.0.0.1:7100","min_state":0,"strict":false}}
```

```json
{"type":"read_result","leaf":"leaf-1","key":{"client":"observer","seq":1},"state":0,"value":0}
```

Default read-only endpoint lookup, showing an emitted null option and its same-connection reply:

```json
{"type":"find_leaf","id":null,"turn":0}
```

```json
{"type":"leaf_endpoint","id":"leaf-1","addr":"127.0.0.1:7001"}
```

Split read-only discovery **body**, not an envelope (compare the unit default `utd_query` below):

```json
"Discover"
```

```json
{"type":"utd_query"}
```

Split `Read` request and successful `Read` response **bodies** at state 0. The illustrative scope is derived from a fictional one-node genesis (`demo`, `root` at `127.0.0.1:7001`, default settings, illustrative boot `[11,22]`); it is not a live route. In a trace, the checked scope comes from `Route.head.scope`. The request's last slot is `null` when there is no prior observation; the response has only three slots.

```json
{"Read":[{"view":[229,224,191,12,4,70,111,71,37,54,185,115,119,29,212,192,35,137,242,69,102,255,59,96,189,183,140,193,16,114,158,88],"revision":0},0,false,null]}
```

```json
{"Read":[{"view":[229,224,191,12,4,70,111,71,37,54,185,115,119,29,212,192,35,137,242,69,102,255,59,96,189,183,140,193,16,114,158,88],"revision":0},0,0]}
```

## Exclusions and coverage audit

- **Skipped, not valid wire tags:** `protocol::Request::FetchResult` (would spell `fetch_result`), `protocol::Reply::Assigned` and `protocol::Event::Assigned` (would spell `assigned`). All three are `#[serde(skip)]` in both directions, not accepted aliases, ignored fields, or earlier steps to expect in this checkout. Use the live result paths above. See [`src/protocol.rs:99–106,190–205,239–252`](../../src/protocol.rs#L99-L106), [reply](../../src/protocol.rs#L190-L205), [event](../../src/protocol.rs#L239-L252).
- **Internal names, not standalone messages:** default `Hold`, `Stage`, `StagedData`, local `Phase`; split `Vote`, `Slot`, coordinator `Phase` names such as `BeginSeal`, `Seal`, or `Complete` (where `Agree`/`Install`/etc. are also phase names, only the typed request entries above are wire tags); offline `Side::{A,B}`, `MergeError`, `SealedBranch`, `Merged`, and split `Replay` (has Serde derives, but not sent; carried pieces are `Decision`/`Image`). Default `Snapshot`, nested `Change`, and split nested `Plan` are payload shapes, not separately addressable message classes. The process `Command::{Modify,Read}` (`op` tagged), stdout event objects, and topology file structs are not TCP messages. See [`src/server/membership.rs:46–66`](../../src/server/membership.rs#L46-L66), [`src/split/server.rs:34–71`](../../src/split/server.rs#L34-L71), [`src/split/server/coordinator.rs:3–24`](../../src/split/server/coordinator.rs#L3-L24), [`src/split/history.rs:200–208,245–267`](../../src/split/history.rs#L200-L208), [replay materialization](../../src/split/history.rs#L245-L267), [`src/replica/split_root.rs:5–41`](../../src/replica/split_root.rs#L5-L41), [`src/client.rs:19–32`](../../src/client.rs#L19-L32), and [`src/topology.rs:47–88`](../../src/topology.rs#L47-L88).

Source-only enumeration counts Serde-enabled variants by **declaring enum**, not unique spellings across connections. “Skipped” means excluded by Serde; reachability within any exchange still depends on the caller, role, scope and state. Split request `Anchor` is included in the Serde count but has no shipped remote sender ([only construction](../../src/split/server/coordinator.rs#L170-L175), [self dispatch](../../src/split/server.rs#L338-L352)); the other 34 split request variants have non-self call paths. Non-enum envelope `Answer`, verify boolean, and object/array payloads are not counted as variants.

| Source enum | Serde-enabled | Skipped |
|---|---:|---:|
| [`protocol::Request`](../../src/protocol.rs#L77-L185) | 23 | 1 |
| [`protocol::Reply`](../../src/protocol.rs#L187-L231) | 11 | 1 |
| [`protocol::Event`](../../src/protocol.rs#L239-L263) | 3 | 1 |
| [`protocol::Change`](../../src/protocol.rs#L71-L75) | 2 | 0 |
| [`server::membership::Chunk<T>`](../../src/server/membership.rs#L61-L66) | 2 | 0 |
| [`split::transport::Incoming`](../../src/split/transport.rs#L51-L55) | 2 | 0 |
| [`split::control::Request`](../../src/split/control.rs#L319-L356) | 35 | 0 |
| [`split::control::Response`](../../src/split/control.rs#L358-L374) | 13 | 0 |
| [`split::control::Plan`](../../src/split/control.rs#L128-L132) | 2 | 0 |

The inventory is based on the declaration attributes, payload definitions and concrete send/receive instantiations, with a bounded static cross-check of tags, field shapes and decoded examples. It is not a packet capture, runtime conformance test, or guarantee about behavior in a different checkout.
