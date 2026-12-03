# Public process-message contract

This is the target's public CLI/OS boundary. Use the client JSONL stream for workloads; TCP peer frames and callback event encodings are internal, not a harness API. The wire catalog is an internal observation aid only: [WIRE_MESSAGES.md](WIRE_MESSAGES.md) (owned separately; companion task `t_3c4ca180`).

## Processes, readiness, and streams

The image contains `tree-server`, `tree-client`, `run-node.sh`, and `run-client.sh` under `/opt/treereplication/bin/`. `TREE_CONFIG` is required by both wrappers and points to one readable JSON topology file shared by all participants. The wrappers map `run-node.sh NODE_ID [--join IP:PORT]` to `tree-server --config "$TREE_CONFIG" --id NODE_ID [--join IP:PORT]`, and `run-client.sh CLIENT_ID [client flags...]` to `tree-client --config "$TREE_CONFIG" --id CLIENT_ID [client flags...]`. IDs are 1–64 ASCII letters, digits, period, underscore, or hyphen.

Bootstrap servers in default mode emit `{"event":"ready","id":"...","addr":"..."}` on stdout immediately after bind; readiness means only that socket is listening. A dynamic join emits the same event only after its attachment and transferred snapshot are installed. Fixed-enrollment mode emits ready only after the complete one-shot enrollment is confirmed and the process has a valid initial attachment. Client ready means its callback listener bound. In default mode, the client callback is a distinct TCP path: choose `--callback` as an address reachable from servers; default `127.0.0.1:0` is suitable only in a shared network namespace. In split mode results travel over the matching request connection, but the callback option is still parsed and the bound address is still reported. The callback is not a cluster-wide ready signal.

Keep stdout intact as JSONL and stderr as diagnostics. Help text is a stdout exception. Fatal parse/config/bind/startup failures exit nonzero and are reported on stderr; command errors are JSONL stdout values and do not terminate the process. Supply exactly one JSON object per input line. The client writes one response record per line, in input order, and processes one command at a time. EOF closes the client cleanly. There is no application shutdown command; stop processes with the supervisor and expect abrupt termination. Do not restart a participant under the same fixed-enrollment lineage.

## Command records

The [JSON Schema](process-messages.schema.json) describes decoded command and output values; the [JSONL examples](process-messages.example.jsonl) are illustrative records, not a single transcript or expected test output. Send only command variants to stdin. Object member casing is exact and unknown fields are rejected.

On stdin, encode `seq`, `delta` and `min_state` as decimal JSON integer tokens, not strings or tokens with a decimal point or exponent. For example, use `1`, not `1.0` or `1e0`. Draft 2020-12 `integer` validates the numeric value, not the original spelling, so schema validation alone does not guarantee that the Rust parser accepts a line. Preserve full 64-bit precision on both streams; converting through an IEEE 754 double can silently change a sequence, state, or value.

- Modify: required `op` string `"modify"`, `seq` unsigned 64-bit integer, `delta` signed 64-bit integer. The idempotency key is `(client --id, seq)`; persist the same `delta` for retries. A new logical mutation requires a fresh sequence. Parallel independent workloads need distinct client IDs. A timeout is ambiguous and may follow successful application.
- Read: required `op` string `"read"`; optional `min_state` unsigned 64-bit integer default `0`; optional `strict` boolean default `false`. Strict means the selected leaf has reached its locally known highest state; it is not a global-latest guarantee.

A client session floor starts at zero and is in-memory only. Only a complete successful result can advance it; timeout/ack does not. A restarted client does not recover the floor or pending key, so preserve the process/session when a mutation outcome is unresolved, especially in split mode.

After the client's ready record, correlate by input order: keep one command outstanding and pair the next result or error with that line. Only a modify result echoes `seq`; read results and errors carry no request identifier. There is no per-command deadline field. The topology's timeout and retry settings govern internal attempts, not an end-to-end deadline; a runner-side wait expiring does not cancel a command or prove that a mutation did not take effect.

## Output records

- Ready: `event="ready"`, `id` string, `addr` socket-address string. It identifies the local process and bound endpoint only.
- Modify result: `event="result"`, `op="modify"`, `seq` unsigned 64-bit, `state` unsigned 64-bit, `value` signed 64-bit, `root` string, `leaf` string. `value` is the application value after that keyed mutation at its returned state; `leaf` is the result-serving node.
- Read result: `event="result"`, `op="read"`, `state` unsigned 64-bit, `value` signed 64-bit, `leaf` string. The state is the answering leaf's applied state.
- Error: `event="error"`, `code` string, `message` string. Messages are human-readable and may differ by mode or release; branch on `code`, not message text. Fatal process failures are reported separately on stderr.

| Code | Meaning |
| --- | --- |
| `invalid_command` | Invalid JSON, missing or wrongly typed fields (including float-form integer inputs), unknown fields, or out-of-range integers. |
| `sequence_conflict` | A previously used key has a different delta. Do not retry that conflicting payload. |
| `state_exhausted` | No state can be assigned for a new mutation. |
| `history_capacity` | Fixed enrollment only: the root is at its 8,192-row cap and did not admit this modify attempt. A matching already-applied key can still be acknowledged at the cap. If an earlier send for this key is still pending, this rejection does not resolve it; keep the original key and delta. |
| `result_timeout` | No complete leaf result arrived within the retry budget. The mutation may have taken effect; retry the identical client ID, sequence, and delta. |
| `unresolved_mutation` | Fixed enrollment only: a different key or delta was submitted while a mutation remains pending. Retry the pending key and original delta first. |
| `read_id_exhausted` | Default mode only: the in-session read request sequence cannot advance. Restart the client only when no mutation is unresolved. |
| `read_timeout` | No eligible leaf answered within the attempt budget at the required state. |

## Configuration and argument mapping

Topology JSON has required `nodes` (1–128 entries). `fanout` defaults to 2 and must be 1–128. Node `id` and numeric `addr` are required; `priority` defaults to 0 (signed integer); optional `parent` must be present for every node in explicit-layout mode (`null` only for the single root). Without any parent fields, nodes are sorted by descending priority then ascending ID and arranged as a fanout-ary heap. Addresses must be unique concrete IP:nonzero-port endpoints. IDs follow the syntax above. Configuration rejects unknown fields. Optional settings and accepted ranges: `rpc_timeout_ms` defaults to 250 (1–10,000); `callback_wait_ms` defaults to 500 (1–30,000); `attempts` defaults to 3 (1–10); `read_hops` defaults to 8 (1–32); `utd_spread` defaults to 2 (0–128); `utd_notify_limit` defaults to 8 (1–128); and `read_fallback` defaults to 2 (0–128). `split_lineage` is absent in default mode; when present, it must satisfy the same 1–64 ASCII ID syntax and enables fixed enrollment. Split mode has separate documented frame, body, history-row, evidence, and concurrency limits in the root protocol README; none imply schedulability.

Client flags: required `--config FILE`, `--id ID`; optional `--root NODE_ID|IP:PORT`, repeatable `--leaf NODE_ID`, `--callback IP:PORT`. Root and leaf values seed discovery; a leaf is not pinned. Callback defaults to `127.0.0.1:0`; port zero asks the OS for a port. Server flags: required `--config FILE`, `--id ID`; optional `--join IP:PORT`. A join address is the new server's own listening endpoint and must be concrete, unique, and reachable by the existing tree. Dynamic join is default-mode only; omit it in fixed-enrollment mode.

## Startup topology examples and smallest workload

`topology.example.json` is an ordinary mutable-topology configuration: start its three listed node processes, then the client. `topology.fixed-enrollment.example.json` opts in with a deployment-specific fresh `split_lineage`; start all listed participants without `--join`, using exactly the same file, and wait for each node's ready record before relying on enrollment. `192.0.2.0/24` addresses are documentation-only TEST-NET values and must be replaced with endpoints routable among the actual containers and client. Never use loopback between separate containers. Leave host user, scheduler policy, network attachments, and actual interfaces to the bench owner.

Smallest command data:

```jsonl
{"op":"modify","seq":1,"delta":7}
{"op":"read","min_state":1,"strict":true}
```

The sample has no required result assertions. The result values, selected leaf and timing depend on execution; use the contract above rather than assuming the illustrative records from the example file occur.

## Source trace

The process contract traces to `src/bin/tree-server.rs` and `src/bin/tree-client.rs` (entrypoint lifecycle and line-oriented stdin), `src/cli.rs` (flags, default callback, ready/error records), `src/client.rs` (`Command` serde shape, retry/error/result generation), `src/split/client.rs` (fixed-enrollment request/result behavior), `src/topology.rs` (JSON defaults, validation, sorting and bounds), `src/server.rs` (join and ready-after-install path), and `src/split/server.rs` (ready after enrollment/attachment). `integrations/tamias/run-node.sh`, `run-client.sh`, `Dockerfile`, and `build.sh` define the package/OS argument mapping. `src/lib.rs::emit` writes one serialized JSON value and newline to stdout. The internal transport reference is separate and not the contract described here.

## Ownership and evidence boundary

Target package owns the image recipe, build wrapper, binary wrappers, topology examples, and this process contract. The runner owns topology substitution, network reachability, startup ordering, per-node and aggregate readiness policy/timeouts, workload scheduling and assertions, stdout/stderr capture, process cleanup, and runner-specific registration. Compatibility cannot be checked without the bench developer's adapter/runner checkout or exact revision, target-registration/config files, invocation and image-loading path, expected readiness/stream API, and supported runtime/kernel requirements. No custom adapter API is assumed here.

Evidence is separated: source contract has been statically traced; the Docker image is not built or inspected because the selected `desktop-linux` engine is unavailable (`docker version` reports missing `dockerDesktopLinuxEngine` named pipe); actual runner/bench compatibility is unverified because the runner adapter/revision is absent. No binaries, workloads, tests, WSL, or services were launched.
