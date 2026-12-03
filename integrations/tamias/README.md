# TreeReplication target package for Tamias

This directory packages the existing Rust target for a Linux container. It does not implement a Tamias scheduler adapter, workload, assertions, or test suite. Runtime compatibility and Tamias execution have not been checked; those belong to the consuming test bench.

## Upstream conventions and boundary

References are pinned to [`tamias-dev/tamias` commit `b22c9241bf02f97763afe6a7a726d1298efdb35d`](https://github.com/tamias-dev/tamias/tree/b22c9241bf02f97763afe6a7a726d1298efdb35d) and [`rssys/tamias-artifact` commit `afb2c1789f29c3dea8a003653c2cafad3cfb3a8e`](https://github.com/rssys/tamias-artifact/tree/afb2c1789f29c3dea8a003653c2cafad3cfb3a8e).

Tamias [`README.md`](https://github.com/tamias-dev/tamias/blob/b22c9241bf02f97763afe6a7a726d1298efdb35d/README.md) describes development host requirements (Linux with scheduler/runtime kernel support, Docker BuildKit, and toolchains), host target smoke tests under `src/project/<target>/test.sh`, and focused runtime tests under `src/tests`. [`src/project/README.md`](https://github.com/tamias-dev/tamias/blob/b22c9241bf02f97763afe6a7a726d1298efdb35d/src/project/README.md) directs targets through `src/project/build.sh <build|pull|fuzz> <target>`, says per-target `build.sh` files are compatibility wrappers, places target defaults in `build_env.sh`, and makes pushing opt-in. These are project-builder conventions, not a promise that an arbitrary application container is automatically a schedulable target. The shared builder additionally expects target-specific Nyx/kernel/config inputs; this package does not invent these values or pretend the shared builder accepts a new generic protocol.

The artifact repository is a separate experiment launcher/results repository. Its [`configs/images.json`](https://github.com/rssys/tamias-artifact/blob/afb2c1789f29c3dea8a003653c2cafad3cfb3a8e/configs/images.json), experiment/workload/environment configs and [`scripts/run_workload.py`](https://github.com/rssys/tamias-artifact/blob/afb2c1789f29c3dea8a003653c2cafad3cfb3a8e/scripts/run_workload.py) describe its pinned experiment images, machine assignments and experiment workflow. They are not a universal target API or required protocol suite. This package does not import its launcher or image definitions.

## Build and copy/install

Copy this directory into a Rust checkout with the matching root `Cargo.toml`, `Cargo.lock`, and `src/`, preserving the relative path `integrations/tamias/`. From the checkout root, build the image (documented command; not run here):

```sh
docker build --pull=false \
  -f integrations/tamias/Dockerfile \
  -t treereplication-target:0.1.0 .
```

The same documented build is available through `sh integrations/tamias/build.sh`; `IMAGE_TAG` overrides its local image tag. The build uses `rust:1.100.0-bookworm` and `debian:bookworm-slim`; Rust dependencies are resolved from the checked-in lockfile with `--locked`. These base-image tags are version-family tags, not immutable registry digests, so a bench requiring bit-for-bit base image reproducibility must pin approved digests itself. The image installs only `/opt/treereplication/bin/tree-server`, `/opt/treereplication/bin/tree-client`, and the two launch wrappers. Mount a topology JSON file read-only into each container and provide its path with `TREE_CONFIG`; do not bake per-run node addresses into the image. `topology.example.json` is illustrative and must be changed for the runner's network before use. For multi-container runs, use addresses reachable from every participant, and set the client callback to a concrete reachable address; `127.0.0.1` is only suitable within a single network namespace.

The image is built locally, not published. To reuse the files in a compatible Linux runtime instead of importing the image, preserve this layout inside the filesystem where the target processes will run, with all four files executable:

```text
/opt/treereplication/bin/
  tree-server
  tree-client
  run-node.sh
  run-client.sh
```

The wrappers `exec` the binaries by absolute path, so this layout is not relocatable. Invoke the wrappers by absolute path or add `/opt/treereplication/bin` to `PATH` as the supplied image does. Image name/tag, image loading and Tamias-specific project registration remain the bench owner's choices.

## Process contract

Run one node per process/container. `run-node.sh NODE_ID [--join IP:PORT]` expands to `tree-server --config "$TREE_CONFIG" --id NODE_ID [--join IP:PORT]`. Omit `--join` for every configured bootstrap node. For a healthy-mode dynamic join, the joining server uses the original, unchanged topology file and supplies its own new reachable bind endpoint with `--join`; that joining node is not added to the config. Example: `run-node.sh n3 --join 192.0.2.13:7100`. This option is unavailable when `split_lineage` is configured.

```sh
docker run --rm --name tr-n0 \
  --mount type=bind,src=/absolute/path/topology.json,dst=/config/topology.json,readonly \
  --env TREE_CONFIG=/config/topology.json \
  --entrypoint run-node.sh treereplication-target:0.1.0 n0
```

The container runs unprivileged. Its process supervisor's termination signal reaches the server because the wrapper `exec`s the binary. The server prints `{"event":"ready","id":"...","addr":"..."}` to stdout after binding its listener; this means that node's socket is listening, not that the whole topology is ready. The bench must wait for each configured node and start clients only after its own cluster-ready policy is met. There is no separate health endpoint or graceful shutdown RPC; stop via the process/container supervisor, and treat termination as abrupt. The server has no restart/persistence guarantee.

`run-client.sh CLIENT_ID [client flags...]` expands to the real `tree-client` and accepts optional flags `--root`, repeatable `--leaf`, and `--callback`. A consuming bench can run it with an interactive stdin stream as follows:

```sh
docker run --rm -i \
  --mount type=bind,src=/absolute/path/topology.json,dst=/config/topology.json,readonly \
  --env TREE_CONFIG=/config/topology.json \
  --entrypoint run-client.sh treereplication-target:0.1.0 workload-a \
  --callback 192.0.2.50:7200
```

Feed one JSON command per stdin line and read one JSON result/error per stdout line. The client prints its `ready` record when the callback listener is bound; wait for that before sending requests. EOF ends the client process. Keep a session single-flight and retain ordered input/output JSONL pairs. Use distinct client IDs for parallel application workloads. Do not treat command-level `error` records as process startup failures.

Commands:

```jsonl
{"op":"modify","seq":1,"delta":7}
{"op":"read","min_state":1,"strict":true}
```

Successful mutation output contains `event=result`, `op=modify`, `seq`, `state`, `value`, `root`, and `leaf`. Successful reads contain `event=result`, `op=read`, `state`, `value`, and `leaf`. Errors contain `event=error`, `code`, and `message`. A mutation timeout does not prove non-execution; retry the exact `(client ID, sequence, delta)` tuple. Reusing an ID/sequence with a different delta is a conflict. Strict reads use the answering leaf's locally known highest state, not a global latest guarantee. Full defaults, config schema, numeric limits, timeout behavior and protocol limitations are documented in the checkout's root `README.md`.

Logs are the processes' stdout/stderr streams; preserve stdout as JSONL if consuming it as the machine interface. This package adds no log collector or log format. Startup/configuration errors are fatal and written by the executable to stderr; command errors are JSONL stdout records. No wrapper performs privileged setup.

## Files and ownership split

Shipped here: pinned multi-stage Linux image recipe, direct target build wrapper, node/client exec wrappers, copy/install/run instructions, and a topology example. The existing root Cargo project supplies both executable entrypoints and the actual protocol implementation.

Still owned by the third-party bench: workload/input generation, assertions and result interpretation, scheduler/control policy, per-node topology/network configuration, readiness aggregation/timeouts, session orchestration and JSONL archival, image registration/loading, cluster teardown policy, and any Tamias-specific `test.sh`, `build_env.sh`, Nyx config/kernel metadata, or project registration not supported by this package. No Tamias hook beyond the cited public build/testing conventions was established; adapt these pieces only against the exact Tamias checkout and its supported target type.

## Source path trace (static inspection only)

- `Dockerfile` copies root `Cargo.toml`, `Cargo.lock`, and `src/`, then builds `tree-server` and `tree-client` with `cargo build --locked --release --bins`. It installs the resulting binaries and the wrappers in the runtime stage. It does not execute them during image build.
- `run-node.sh` and `run-client.sh` validate required environment/arguments and use `exec`; argument mapping reaches `src/bin/tree-server.rs` / `src/bin/tree-client.rs`. `src/cli.rs` parses `--config`, `--id`, client root/leaf/callback options and emits readiness JSON. `Topology::load` in `src/topology.rs` loads the supplied config and validates IDs, addresses, and parent/root structure; server binding and its readiness emission are in `src/server.rs` and `src/bin/tree-server.rs`.
- The client binary reads stdin line-by-line and emits one JSON record for each parsed command (`src/bin/tree-client.rs`). `Command` parsing and modify/read mapping are in `src/client.rs`; server-side request handlers, replication, callback results, and read routing are in `src/server.rs`. Results are emitted through `emit` in `src/lib.rs`. The JSONL stream is the public harness interface; internal length-prefixed TCP frames are not the adaptation API.
- Shutdown is process-level: the wrapper `exec`s the server and no application shutdown operation is defined. A supervisor sends termination; no graceful shutdown semantics are claimed.

This is a static source/package trace only. No image build, binary build, test, launch, cluster, scheduler, privileged setup, or Tamias run was performed for this package. Runtime execution and bench compatibility are deferred, not passed or blocked.

## Fixed-enrollment example and process schema

`topology.example.json` is the ordinary default-mode bootstrap example. The addresses in it use documentation-only TEST-NET space; substitute addresses routable among every container and callback target. Never use loopback across separate network namespaces. `topology.fixed-enrollment.example.json` is a separate opt-in example containing `split_lineage`; replace that value with a fresh unique lineage for this deployment, use the same configuration on every participant, start every listed server without `--join`, and wait for each ready event. Fixed enrollment is incompatible with dynamic joins and branch repair; it requires all participants and in-memory state to remain available as described in the root protocol README.

The complete process contract, command/result/error/readiness shapes, field types/defaults, EOF and stream handling, callback-mode distinction, and runner ownership boundary are in [PROCESS_MESSAGES.md](PROCESS_MESSAGES.md). The machine-readable JSON Schema is [process-messages.schema.json](process-messages.schema.json), with data-only records in [process-messages.example.jsonl](process-messages.example.jsonl). These describe the public CLI/OS interface only; internal TCP framing is not a client API. For internal observation/catalog details, see [WIRE_MESSAGES.md](WIRE_MESSAGES.md) (maintained by the companion wire-contract task, not shipped as a public harness contract).

No universal Tamias adapter API has been asserted. Independent of whether a Linux engine is available, checking custom bench compatibility requires the bench developer's actual adapter/runner checkout or exact revision, project registration and configuration, invocation and image-loading procedure, expected ready/log stream hooks, plus the bench's required Linux kernel/runtime features. Package-source evidence, local image evidence, and actual bench compatibility are separate gates; this package has source inspection only. Runner-owned responsibilities remain workload/assertions, scheduler integration, network setup, aggregate readiness, log capture, process teardown, and target registration.
