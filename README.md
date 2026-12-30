# Safka

An educational, Kafka-inspired message broker built in Rust. Maintained by [Naman](https://github.com/Naman09back).

![Rust](https://img.shields.io/badge/Rust-2021-ed6a35?logo=rust) ![Tokio](https://img.shields.io/badge/runtime-Tokio-4c8eda) ![Protocol](https://img.shields.io/badge/protocol-NDJSON-7c3aed)

Safka is a deliberately small event-streaming broker for learning the mechanics behind partitions, offsets, consumer groups, rebalancing, and append-only logs. It is **not Kafka-compatible and is not intended for production workloads**. It is a systems-design project with a browser dashboard that makes its state easy to explore.

## Why it is interesting

- **Durable append-only logs** — each topic partition writes NDJSON records to disk and restores its offset after restart.
- **Multi-topic, partitioned routing** — topics are created lazily; producers can select a partition or use round-robin routing.
- **Consumer groups** — consumers in the same topic/group split partitions and rebalance when membership changes.
- **Explicit wire protocol** — newline-delimited JSON avoids relying on arbitrary TCP packet boundaries.
- **Built-in admin dashboard** — inspect topics, partition offsets, and retained record counts at `http://localhost:8080`.
- **Quality gates** — unit tests plus GitHub Actions formatting, linting, and test checks.

## Architecture

```text
NDJSON producer ──> TCP :9000 ──> Topic ──> Partition log (.jsonl)
                                      │              │
                                      └── consumer groups / offsets

Browser ─────────> HTTP :8080 ──> /api/v1/topics ──> live dashboard
```

## Run it

Use a dedicated data directory and a single broker process. Keep the partition count stable when reusing logs. Both ports are published on localhost by default.

### Local Rust toolchain

```bash
cargo run
# Dashboard: http://localhost:8080
```

### Docker

```bash
docker compose up --build
```

The broker persists logs beneath `data/` locally, or in the named Docker volume. Configuration is environment-based so it works in terminals, containers, and CI:

| Variable | Default | Meaning |
| --- | --- | --- |
| `SAFKA_HOST` | `127.0.0.1` | Bind address (Docker binds all container interfaces) |
| `SAFKA_PORT` | `9000` | TCP broker port |
| `SAFKA_HTTP_PORT` | `8080` | Dashboard/admin port |
| `SAFKA_DATA_DIR` | `data` | Directory for partition logs |
| `SAFKA_PARTITIONS` | `3` | Partitions created per new topic |
| `SAFKA_RETENTION` | `1000` | In-memory records retained per partition |

## Try the protocol

Every TCP request and response is one JSON object followed by a newline (NDJSON). This makes the protocol safe for partial or batched TCP reads.

Produce two messages:

```bash
printf '{"type":"produce","topic":"orders","key":"42","value":"created"}\n' | nc localhost 9000
printf '{"type":"produce","topic":"orders","value":"paid","partition":1}\n' | nc localhost 9000
```

Example acknowledgement:

```json
{"type":"ack","topic":"orders","partition":0,"offset":0}
```

Start a consumer (it remains connected and streams records):

```bash
(printf '{"type":"subscribe","topic":"orders","group":"billing","consumer":"worker-1","from":"earliest"}\n'; cat) | nc localhost 9000
```

Keep the TCP connection open in both directions after subscribing. Additional input ends the subscription. Use `"from":"latest"` for future records in a new group. Saved offsets take precedence over this setting. Group IDs must be 1?96 bytes and consumer IDs 1?128 bytes. Send `{"type":"ping"}` for a liveness response. The lightweight HTTP API exposes `GET /health` and `GET /api/v1/topics`.

## Design notes and limits

The broker syncs partition logs before acknowledging writes. It restores topics on startup and serves only the retained tail of each partition. A lagging consumer skips older records. Disk logs grow until you archive them offline.

After each record is written to a subscriber socket, Safka saves the next group offset in the topic directory. A socket write cannot confirm application processing. Disconnects or rebalances can cause missed or repeated deliveries. Use a new group name to replay retained records.

Commands are limited to 1 MiB including the newline. Delivery reads up to 16 records per batch and times out stalled writes after 10 seconds. Disk operations are synchronous. Use trusted local clients. Safka has no authentication, TLS, transactions or replication.

## Development

```bash
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
cargo build --locked
# TCP and HTTP integration test with Node.js 22+
node --test tests/broker.mjs
```

## Roadmap

- [ ] Segment log rotation and retention cleanup
- [ ] Consumer acknowledgements and configurable delivery windows
- [ ] Authentication and TLS
- [ ] Replication and leader election
