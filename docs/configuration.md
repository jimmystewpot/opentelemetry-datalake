# Configuration Reference

`opentelemetry-datalake` is configured using a TOML file (defaulting to `config.toml` in the working directory) and environment variables.

## Overview

The configuration is divided into several main sections:

- `[server]`: OTLP receiver settings.
- `[iceberg]`: Apache Iceberg storage sink settings (optional).
- `[kafka]`: Kafka storage sink settings (optional).
- `[starrocks]`: StarRocks Stream Load sink settings (optional).
- `[elasticsearch]`: Elasticsearch & OpenSearch data streams sink settings (optional).
- `[parquet]`: Apache Parquet direct streaming storage sink settings (optional).
- `[telemetry]`: Internal self-monitoring telemetry settings (part of the core pipeline).

One of `[iceberg]`, `[kafka]`, `[starrocks]`, `[elasticsearch]`, or `[parquet]` must be provided.

## Global Environment Overrides

All configuration values can be overridden using environment variables prefixed with `OTEL_DATALAKE_`. Use underscores to navigate nested sections.

Example:
- `OTEL_DATALAKE_SERVER_GRPC_ADDR=0.0.0.0:4317` overrides `server.grpc_addr`.
- `OTEL_DATALAKE_ICEBERG_CATALOG_URI=http://my-catalog:8181` overrides `iceberg.catalog_uri`.

---

## Server Section (`[server]`)

Configures the OTLP receiver that listens for incoming telemetry data.

| Field | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `grpc_addr` | String | `"127.0.0.1:4317"` | Socket address for the gRPC OTLP receiver. |
| `http_addr` | String | `"127.0.0.1:4318"` | Socket address for the HTTP/JSON OTLP receiver. |
| `admin_addr` | String | `null` | Optional socket address for the admin HTTP server (e.g. `"127.0.0.1:9090"`). Must bind to loopback or a private non-wildcard interface and use a distinct port from `grpc_addr` and `http_addr` for port isolation. |
| `max_body_bytes` | Integer | `16777216` (16 MiB) | Maximum decompressed request payload size in bytes for gRPC (`max_decoding_message_size`) and HTTP (`DefaultBodyLimit::max` and decompressed stream cap). Minimum `1024` (1 KiB). |
| `max_concurrent_requests` | Integer | `256` | Maximum concurrent in-flight requests per protocol listener before shedding. Minimum `1`. |
| `ingest_send_timeout_ms` | Integer | `500` | Maximum wait in milliseconds on a full downstream channel or concurrency semaphore before shedding with gRPC `UNAVAILABLE` / HTTP `503` + `Retry-After: 1`. Minimum `1`. |

---

## Iceberg Section (`[iceberg]`)

Configures the Apache Iceberg sink. This sink converts OTLP data into Apache Arrow `RecordBatch`es and commits them to Iceberg tables.

| Field | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `catalog_name` | String | `"datalake"` | Logical catalog name passed to the Iceberg catalog loader. |
| `catalog_type` | String | `"Rest"` | Type of Iceberg catalog. Options: `Rest`, `Glue`, `S3Tables`. |
| `catalog_uri` | String | (Required) | URI for the Iceberg catalog. |
| `warehouse` | String | (Required) | Base location for the Iceberg warehouse (e.g., `s3://bucket/path/`). |
| `table_identifier` | String | (Required) | Default table identifier (e.g., `db.table`). |
| `logs_table_identifier` | String | `null` | Table for logs. If null, `table_identifier` is used. |
| `traces_table_identifier` | String | `null` | Table for traces. If null, `table_identifier` is used. |
| `metrics_table_identifier` | String | `null` | Table for metrics. If null, `table_identifier` is used. |
| `schema_mode` | String | `"fixed"` | How to handle schema validation. Options: `fixed`, `auto`, `catalog`. |
| `partition_granularity`| String | `"hourly"` | Time-based partitioning for `dry_run` simulation (`hourly`, `daily`). Live Iceberg tables follow the table's catalog `PartitionSpec`. |
| `log_dropped_fields` | Boolean | `true` | Whether to log warnings when fields are dropped due to schema mismatch. |
| `buffer` | Map | `null` | Unified [`SinkBuffer`](buffer.md) configuration (`mode`, `max_buffer_bytes`, `max_batch_size_bytes`, `max_batch_interval_sec`, `max_batch_records`, `overflow_policy`, `max_attempts`, `dead_letter_path`, etc.). |
| `batching` | Map | `null` | Deprecated legacy commit-batching alias for `[iceberg.buffer]`. Cannot be combined with `[iceberg.buffer]`. |
| `dry_run` | Boolean | `false` | If true, simulates commits without talking to a live catalog. |
| `properties` | Map | `{}` | Additional catalog-specific properties (e.g., S3 endpoint, credentials). |

### Iceberg Buffering (`[iceberg.buffer]` and legacy `[iceberg.batching]`)

Prefer `[iceberg.buffer]` (see [`docs/buffer.md`](buffer.md) for all buffer, retry, disk-spill, and dead-letter fields). Legacy `[iceberg.batching]` remains supported as a deprecated alias, but specifying both `[iceberg.buffer]` and `[iceberg.batching]` is rejected at startup:

| Field | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `max_batch_size_bytes` | Integer | `134217728` | Max size in bytes before triggering a flush (default 128 MiB when neither `[iceberg.buffer]` nor `[iceberg.batching]` overrides it). |
| `max_batch_interval_sec`| Integer | `60` | Max time in seconds between flushes. |
| `max_batch_records` | Integer | `null` | Optional maximum accumulated records before triggering a flush. |

---

## Kafka Section (`[kafka]`)

Configures the Kafka sink.

| Field | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `brokers` | String | `"localhost:9092"` | Comma-separated list of Kafka brokers. |
| `logs_topic` | String | `"telemetry-logs"` | Kafka topic for logs. |
| `traces_topic` | String | `"telemetry-traces"`| Kafka topic for traces. |
| `metrics_topic` | String | `"telemetry-metrics"`| Kafka topic for metrics. |
| `logs_format` | String | `"json"` | Serialization format for logs (`"json"` or `"ipc"`). |
| `traces_format` | String | `"json"` | Serialization format for traces (`"json"` or `"ipc"`). |
| `metrics_format` | String | `"json"` | Serialization format for metrics (`"json"` or `"ipc"`). |
| `logs_partition_key` | String | `null` | Optional column name used to partition and key log batches. |
| `traces_partition_key` | String | `null` | Optional column name used to partition and key trace batches. |
| `metrics_partition_key` | String | `null` | Optional column name used to partition and key metric batches. |
| `order_by` | Map | `null` | Optional chronological pre-sorting columns per signal. |
| `flush_timeout_ms` | Integer | `10000` | Maximum time in milliseconds to wait for in-flight messages in `librdkafka` to flush during graceful shutdown (must be > 0). |
| `buffer` | Map | `null` | Unified [`SinkBuffer`](buffer.md) configuration (`mode`, `max_buffer_bytes`, `max_batch_size_bytes`, `max_batch_interval_sec`, `max_batch_records`, `overflow_policy`, `max_attempts`, `dead_letter_path`, etc.). |
| `batching` | Map | `null` | Deprecated legacy batching alias for `[kafka.buffer]`. Cannot be combined with `[kafka.buffer]`. |
| `options` | Map | `{}` | Additional `librdkafka` configuration options. |

### Kafka Buffering (`[kafka.buffer]` and legacy `[kafka.batching]`)

When neither `[kafka.buffer]` nor `[kafka.batching]` is specified, `KafkaSink` defaults to [`BufferConfig::passthrough()`](buffer.md) (`max_batch_records = 1`, `max_batch_interval_sec = 0`) so each incoming batch is leased, sorted, partition-sliced, and serialized via `Lease::prepare` on the Tokio blocking pool without artificial coalescing latency. Configure `[kafka.buffer]` to enable multi-batch coalescing, NVMe `disk` buffering, retry backoff, or dead-letter quarantine. Specifying both `[kafka.buffer]` and `[kafka.batching]` is rejected at startup.

---

## StarRocks Section (`[starrocks]`)

Configures the StarRocks Stream Load sink. See [`docs/starrocks.md`](starrocks.md) for a full operator guide including Arrow IPC version requirements and V1 vs V2 trade-offs.

| Field | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `frontend_urls` | `[String]` | (Required) | One or more StarRocks FE HTTP URLs. Round-robin failover is applied. |
| `database` | String | (Required) | Target StarRocks database. |
| `username` | String | (Required) | StarRocks username. |
| `password` | String | `null` | StarRocks password. **Supply via `OTEL_DATALAKE_STARROCKS__PASSWORD` env var** — never in config files. |
| `format` | String | `"ipc"` | Wire format: `"ipc"` (Arrow IPC, recommended), `"json"`, or `"csv"`. |
| `transaction_mode` | String | `"v1"` | `"v1"` (at-least-once) or `"v2"` (exactly-once, two-phase commit). |
| `max_payload_bytes` | Integer | `104857600` | Hard payload size limit in bytes (100 MiB). Must be ≤ BE `stream_load_max_mb`. |
| `connect_timeout_secs` | Integer | `10` | TCP connection timeout in seconds. |
| `request_timeout_secs` | Integer | `600` | HTTP read/request timeout in seconds. |
| `max_retries` | Integer | `3` | SDK-level retries per request before backpressure. |
| `retry_interval_secs` | Integer | `1` | Delay between retries in seconds. |
| `buffer` | Map | `null` | Unified [`SinkBuffer`](buffer.md) configuration (`mode`, `max_buffer_bytes`, `max_batch_size_bytes`, `max_batch_interval_sec`, `max_batch_records`, `overflow_policy`, `max_attempts`, `dead_letter_path`, etc.). |
| `batching` | Map | `null` | Deprecated legacy micro-batch alias for `[starrocks.buffer]`. Cannot be combined with `[starrocks.buffer]`. |
| `order_by` | Map | `null` | Optional chronological pre-sorting columns per signal. |
| `tls` | Map | `{}` | Standard TLS configuration (`ca_cert_path`, `verification`). |

### StarRocks Buffering (`[starrocks.buffer]` and legacy `[starrocks.batching]`)

Prefer `[starrocks.buffer]` (see [`docs/buffer.md`](buffer.md) for all buffer, retry, disk-spill, and dead-letter fields). Legacy `[starrocks.batching]` remains supported as a deprecated alias, but specifying both `[starrocks.buffer]` and `[starrocks.batching]` is rejected at startup:

| Field | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `max_batch_size_bytes` | Integer | `52428800` | Max accumulated Arrow byte size per lease before flushing (50 MiB in `[starrocks.batching]`; 64 MiB default in `[starrocks.buffer]`). |
| `max_batch_interval_sec` | Integer | `30` | Max time in seconds between flushes. |
| `max_batch_records` | Integer | `null` | Optional max accumulated records before flushing. |

### StarRocks Table Mapping (`[starrocks.table_mapping]`)

Two variants are supported. Set `type` to select.

**`per_signal`** — a dedicated table per signal type (recommended):

```toml
[starrocks.table_mapping]
type    = "per_signal"
logs    = "otel_logs"
metrics = "otel_metrics"
traces  = "otel_traces"
```

**`unified`** — all signals to one table with an injected discriminator column:

```toml
[starrocks.table_mapping]
type               = "unified"
table              = "otel_all"
signal_type_column = "signal_type"  # injected; values: "logs", "metrics", "traces"
```

The target table DDL must include `signal_type_column` when using `unified` mode.

---

## Elasticsearch Section (`[elasticsearch]`)

Configures the Elasticsearch & OpenSearch data streams sink. See [`docs/elasticsearch.md`](elasticsearch.md) for an in-depth operator guide including template setup, AWS SigV4, and partial bulk retry mechanics.

| Field | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `endpoints` | `[String]` | (Required) | One or more cluster node HTTP URLs. Atomic round-robin and endpoint cooldowns apply. |
| `data_streams` | Map | (Required) | Data stream mapping for `logs`, `metrics`, and `traces`. |
| `auth` | Map | `{ type = "none" }` | Authentication configuration (`none`, `basic`, `api_key`, `bearer`, `aws_sigv4`). |
| `tls` | Map | `{}` | Standard TLS configuration (`ca_cert_path`, `verification`). |
| `unpack_attributes` | Boolean | `true` | Unpack JSON-stringified map/struct attributes into native JSON objects. |
| `gzip_compression` | Boolean | `true` | Compress bulk request payloads using gzip `Content-Encoding`. |
| `max_concurrent_requests` | Integer | `8` | Maximum concurrent outbound bulk requests throttled by semaphore. |
| `max_payload_bytes` | Integer | `20971520` | Maximum serialized bulk payload size in bytes (20 MiB). |
| `connect_timeout_secs` | Integer | `10` | TCP connection timeout in seconds. |
| `request_timeout_secs` | Integer | `30` | HTTP request timeout in seconds. |
| `max_retries` | Integer | `3` | Maximum SDK-level retries for transient HTTP errors (429/503/network). |
| `retry_interval_secs` | Integer | `1` | Delay between retries in seconds (overridden dynamically by `Retry-After`). |
| `validate_on_startup` | Boolean | `true` | Validate cluster health and data stream index templates during startup. |
| `buffer` | Map | `null` | Unified [`SinkBuffer`](buffer.md) configuration (`mode`, `max_buffer_bytes`, `max_batch_size_bytes`, `max_batch_interval_sec`, `max_batch_records`, `max_inflight_leases`, `dead_letter_path`, etc.). |
| `batching` | Map | `null` | Deprecated legacy micro-batch alias for `[elasticsearch.buffer]`. Cannot be combined with `[elasticsearch.buffer]`. |
| `order_by` | Map | `null` | Optional pre-sorting columns per signal (see below). |

### Elasticsearch Data Streams (`[elasticsearch.data_streams]`)

```toml
[elasticsearch.data_streams]
logs    = "logs-otel-default"
metrics = "metrics-otel-default"
traces  = "traces-otel-default"
```

### Elasticsearch Authentication (`[elasticsearch.auth]`)

* **None**: `{ type = "none" }`
* **Basic**: `{ type = "basic", username = "elastic", password = "secret" }` (Supply password via `OTEL_DATALAKE_ELASTICSEARCH__AUTH__PASSWORD` env var).
* **API Key**: `{ type = "api_key", api_key = "<base64_encoded_api_key>" }`
* **Bearer Token**: `{ type = "bearer", token = "<jwt_or_oauth_token>" }`
* **AWS SigV4**: `{ type = "aws_sigv4", region = "us-east-1", service = "es" }` (Requires `--features aws`).

### Elasticsearch Buffering (`[elasticsearch.buffer]` and legacy `[elasticsearch.batching]`)

Prefer `[elasticsearch.buffer]` (see [`docs/buffer.md`](buffer.md) for all buffer, retry, disk-spill, and dead-letter fields). When `[elasticsearch.buffer]` is not explicitly set, `max_inflight_leases` defaults to `max_concurrent_requests` (`8`). Legacy `[elasticsearch.batching]` remains supported as a deprecated alias, but specifying both `[elasticsearch.buffer]` and `[elasticsearch.batching]` is rejected at startup:

| Field | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `max_batch_size_bytes` | Integer | `10485760` | Max accumulated Arrow byte size per lease before flushing (10 MiB in `[elasticsearch.batching]`; 64 MiB default in `[elasticsearch.buffer]`). |
| `max_batch_records` | Integer | `50000` | Max accumulated records before flushing. |
| `max_batch_interval_sec` | Integer | `10` | Max time in seconds between flushes. |

### Chronological Pre-Sorting (`[elasticsearch.order_by]`)

All sinks (Iceberg, Kafka, StarRocks, and Elasticsearch) support in-memory chronological pre-sorting using `[<sink>.order_by]`:

```toml
[elasticsearch.order_by]
logs    = ["timestamp ASC", "service_name ASC NULLS LAST"]
metrics = ["timestamp ASC", "name ASC"]
traces  = ["timestamp ASC"]
on_missing_column = "skip" # "skip" (default) or "error"
```

### Standard TLS Configuration (`[<sink>.tls]`)

Outbound HTTP sinks (`elasticsearch` and `starrocks`) share a standardized TLS configuration block:

```toml
[elasticsearch.tls] # or [starrocks.tls]
ca_cert_path = "/etc/ssl/certs/custom-ca.pem"
verification = "full" # "full" (default)
```

| Field | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `ca_cert_path` | String | `null` | Optional path to a custom PEM-encoded Certificate Authority file. Validated at startup. |
| `verification` | String | `"full"` | TLS verification mode: `"full"` (validates CA chain and hostname; default). Disabling verification is rejected for security. |
| `insecure_skip_verify` | Boolean | `null` | Backward-compatibility alias for `verification = "disabled"`. Disabling verification is rejected for security. |

---

## Parquet Section (`[parquet]`)

Configures the Apache Parquet streaming sink. This sink streams telemetry signals directly into partitioned Parquet files on object storage (S3, GCS, Azure Blob) or local filesystems via Apache OpenDAL, with optional binary Variant encoding for attributes.

| Field | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `storage_uri` | String | `"file://./data"` | Storage URI (`file://`, `s3://`, `gcs://`, `gs://`, `azblob://`, `abfs://`, or `memory://` for ephemeral/testing use). |
| `node_id` | String | `"default-node"` | Unique node identifier used for collision-free file naming. |
| `compression` | String / Table | `"zstd"` | Page compression codec: `"zstd"` (with optional level), `"snappy"`, `"lz4raw"`, `"gzip"`, or `"uncompressed"`. |
| `compression_level` | Integer | `null` | Optional Zstd compression level (e.g. `3`). When specified with `compression = "zstd"`, sets the compression level. |
| `max_file_size_bytes` | Integer | `67108864` (64 MiB) | Maximum file size in bytes before triggering a roll. `0` disables size-based rolling. |
| `max_file_interval_sec` | Integer | `60` | Maximum seconds before an active partition writer is closed and flushed. `0` disables interval-based rolling. |
| `max_records` | Integer | `500000` | Maximum records per file before triggering a roll. `0` disables record-based rolling. |
| `max_open_partitions` | Integer | `16` | Maximum concurrently open partition writers before LRU eviction kicks in. |
| `max_concurrent_uploads` | Integer | `16` | Maximum active concurrent background upload tasks before applying backpressure. |
| `global_memory_limit_bytes` | Integer | `1073741824` (1 GiB) | Maximum aggregate buffer memory before oldest writer eviction. `0` disables memory-based eviction. |
| `variant_encoding` | Boolean | `true` | Enables binary encoding of semi-structured attributes conforming to Apache Parquet / Spark Variant. |
| `partition_pattern` | String | `"signal={signal}/date={date}/hour={hour}"` | Partition directory hierarchy template. |
| `storage_options` | Table | `{}` | Backend-specific storage options (e.g. `endpoint`, `region`, `access_key_id`, `secret_access_key`). |

---

## Telemetry Section (`[telemetry]`)

Configures how `opentelemetry-datalake` exports its own internal telemetry (self-monitoring). Self-telemetry OTLP export is **opt-in** (`enabled = false` by default) to prevent self-referential OTLP feedback loops when the pipeline binds to `:4317` / `:4318` without an external collector. When `enabled = false`, structured `tracing` logs are still emitted to `stdout`.

| Field | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `enabled` | Boolean | `false` | Enables OTLP gRPC export of internal traces and metrics. Must point to a collector distinct from `[server].grpc_addr` and `[server].http_addr`. |
| `otlp_endpoint` | String | `"http://localhost:4317"` | OTLP gRPC endpoint for internal telemetry (used when `enabled = true`). |
| `service_name` | String | `"otel-datalake"` | Service name for internal telemetry (`service.name` resource attribute). |
| `region` | String | `null` | Cloud region tag to attach to internal telemetry (`cloud.region` resource attribute; falls back to `REGION` env var). |

> **Loopback Safeguard**: When `telemetry.enabled = true`, startup validation (`--check` and normal boot) rejects any `otlp_endpoint` whose host (`localhost`, `127.0.0.1`, `[::1]`, `0.0.0.0`, or listener IP) and port match `[server].grpc_addr` or `[server].http_addr`.

---

## Example Configuration (`config.toml`)

```toml
[server]
grpc_addr = "0.0.0.0:4317"
http_addr = "0.0.0.0:4318"

[telemetry]
enabled = true
otlp_endpoint = "http://jaeger:4317"
service_name = "otel-datalake-prod"

[iceberg]
catalog_name = "datalake"
catalog_type = "Rest"
catalog_uri = "http://iceberg-catalog:8181"
warehouse = "s3://telemetry-warehouse/"
logs_table_identifier = "otel.logs"
traces_table_identifier = "otel.traces"
metrics_table_identifier = "otel.metrics"
schema_mode = "catalog"
partition_granularity = "hourly"

[iceberg.properties]
"s3.endpoint" = "http://minio:9000"
"s3.access-key-id" = "admin"
"s3.secret-access-key" = "password"
"s3.region" = "us-east-1"
"s3.path.style.access" = "true"

[iceberg.buffer]
max_batch_size_bytes = 67108864
max_batch_interval_sec = 30
```

Or to use the Elasticsearch / OpenSearch sink:

```toml
[server]
grpc_addr = "0.0.0.0:4317"
http_addr = "0.0.0.0:4318"

[telemetry]
enabled = true
otlp_endpoint = "http://otel-collector:4317"
service_name = "otel-datalake"

[elasticsearch]
endpoints = ["https://es01:9200", "https://es02:9200"]
gzip_compression = true
max_concurrent_requests = 8

[elasticsearch.data_streams]
logs    = "logs-otel-default"
metrics = "metrics-otel-default"
traces  = "traces-otel-default"

[elasticsearch.auth]
type = "api_key"
api_key = "VnVhQ2ZHY0JDZGJrUW0tZTVhT3g6dWkybHAyYXhUTm1zeW5rNVliY1RtZw=="

[elasticsearch.tls]
ca_cert_path = "/etc/ssl/certs/es-ca.crt"
verification = "full"

[elasticsearch.buffer]
max_batch_size_bytes = 10485760 # 10 MiB
max_batch_records = 50000
max_batch_interval_sec = 5

[elasticsearch.order_by]
logs = ["timestamp ASC", "service_name ASC"]
metrics = ["timestamp ASC", "name ASC"]
traces = ["timestamp ASC"]
```
