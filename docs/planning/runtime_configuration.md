# Runtime connection configuration — P1.3c

Simulator and Bronze/Silver Spark jobs share
`digital_payments_lakehouse.runtime_config`. Connection precedence is:
**explicit CLI/Python override > process environment > YAML > development default**.
`None` means unspecified; an explicitly empty/whitespace value is an error, not
a request to silently use a lower-priority identity or endpoint.

| Connection | Environment | YAML | CLI / Python override |
| --- | --- | --- | --- |
| Kafka bootstrap | `KAFKA_BOOTSTRAP_SERVERS` | `kafka.bootstrap_servers` | `--kafka-bootstrap` / `kafka_bootstrap_servers` |
| Payment topic | `KAFKA_TOPIC_PAYMENT_EVENTS` | `kafka.topic_payment_events` | `--kafka-topic` / `kafka_topic_payment_events` |
| Object endpoint | `MINIO_ENDPOINT` | `minio.endpoint_url` | `--minio-endpoint` / `minio_endpoint` |
| Access identity | `MINIO_ACCESS_KEY` | `minio.access_key` | Python API only |
| Secret | `MINIO_SECRET_KEY` | `minio.secret_key` | Python API only |
| G0 bucket | `MINIO_BUCKET_GROUND_TRUTH` | `minio.bucket_ground_truth` | simulator `--minio-bucket` / `minio_ground_truth_bucket` |

The CLI columns apply to simulator/Bronze where that operation exists. Silver
uses the shared Spark factory and therefore environment/YAML connection resolution;
its existing job-specific flags are unchanged. Credentials have no new command-line
flags. Pass them through the process environment or a private config file; do not
put them in shell history. `.env` is not read by Python automatically: Compose or
the caller must inject the intended variables. Root bootstrap `MINIO_ROOT_*`
variables do not implicitly become application credentials.

Use from the repository root, for example:

```powershell
& .venv-app/Scripts/python.exe -m simulator.payment_generator --config config/config.yaml --kafka-topic demo.payment.events --dry-run --n-tx 2
```

Explicit `--kafka-topic` overrides environment/YAML. Omitting that flag now honors
environment/YAML instead of argparse's former hardcoded topic. Simulator's
`--kafka-bootstrap` and `--minio-endpoint` provide matching explicit overrides.
Dry-run remains offline. Configuring a G0 bucket alone does not enable an upload:
the existing explicit `--minio-bucket` publication opt-in is retained.

For Python callers, `PaymentSimulator(..., connection_overrides={...})` uses the
rightmost field names in the table. Existing `get_spark_session` endpoint/access/
secret arguments remain explicit overrides, then fall through to the same resolver.

## Validation and compatibility changes

- Missing/unreadable files, invalid UTF-8/YAML, non-mapping root/connection/simulator
  sections and non-mapping simulator rates now raise `ConfigurationError`. They no
  longer silently switch to defaults. Empty YAML is an intentional empty mapping.
- Effective connection values must be non-empty strings. This is connection-level
  validation, not full SRS business-config or network reachability validation.
- Defaults preserve the local development identities pending scoped-service-account
  work. Both clients now default to the same localhost endpoint; container callers
  must inject the internal endpoint explicitly, as the existing Compose does.
- Parser diagnostics do not echo YAML values or the parser exception chain.
  `Connections` repr hides access/secret fields; Spark initialization no longer
  logs access identity or endpoint values. This is not encryption of in-memory data.
- Spark may reuse a pre-existing context. The factory verifies actual Hadoop S3A
  endpoint/access/secret settings before returning. A mismatch raises a redacted
  error requiring a fresh process; it does not stop the other caller's context.
- Required CI integrations mount `config/` read-only. Images do not embed a private
  runtime configuration; rebuilding source alone does not supply config files.

No Kafka offset policy, producer retry, G0 error handling, simulator timeline or
seed behavior was changed. Those remain their roadmap milestones. Service-account
creation, bootstrap injection and final persistent-main-stack adoption remain P1.3
work; this batch does not mark that whole milestone DONE.

[Evidence](../evidence/P1.3/2026-12-03-runtime-config.md) ·
[Learning](../learning/P1.3/2026-12-03-runtime-config.md).
