# sync-influx

Consumes tenant Kafka topics and writes numeric sensor readings into
InfluxDB, one bucket per tenant.

## What it does

1. Pattern-subscribes to every tenant topic (`SOURCE_TOPIC_PATTERN`,
   e.g. `.*-topic`) with a stable, shared consumer group — critical
   fix from the original version, which used a random group id per
   process and silently duplicated every message across replicas while
   losing its place entirely on every restart.
2. Validates its own envelope needs independently of whatever the
   router already checked (`time`, `deviceInfo.tenantName`,
   `deviceInfo.devEui`, an `object` dict) — per the platform's
   architecture, each consumer validates its own shape/business rules
   against the shared DLQ, tagged with its own `source_service` and a
   `failure_type` from the shared taxonomy (`object_shape_invalid`,
   `business_rule_failed`, `downstream_dependency_error`).
3. Extracts numeric fields from `object` (non-numeric ones, like
   `"Node_type": "LMS01-LB"`, are skipped and logged, not fatal) — a
   message with *no* numeric fields at all is a business-rule DLQ,
   since a point with zero fields isn't something InfluxDB can
   meaningfully store.
4. Maps `deviceProfileName` to an InfluxDB measurement name and a
   `sensorGroup` tag via a JSON mapping file (`PROFILE_MAPPING_PATH`),
   loaded once at startup. New device profiles show up rarely (roughly
   every few months), so this is a deliberate load-once design, not
   hot-reloaded — add a profile by editing the file/ConfigMap and
   restarting (a `kubectl rollout restart` in Kubernetes, zero
   downtime).
5. Writes the point, with retry-before-DLQ for transient write
   failures (structured via `try`/`except`/`else` — see below).
6. Commits the Kafka offset only after the message is fully handled.

## Key decisions

- **Explicit timestamp parsing**, not trusting the InfluxDB client's
  own string-to-timestamp handling implicitly. This project hit two
  separate timestamp-parsing landmines that turned on
  library/environment internals behaving a certain way; parsing with
  `dateutil.isoparse` (with the same nanosecond-truncation defense as
  `sync-measurement`) keeps this predictable and under test.
- **Success-path bookkeeping is structurally isolated from the retry
  logic**, via `try`/`except`/`else` — same fix as `router`, applied
  here from the start rather than after a bug. `build_point()` hands
  back the measurement name explicitly rather than the caller reaching
  into the `Point` object's private `_name` attribute afterward.
- **Device profile mapping is load-once, not hot-reloaded.** An earlier
  version polled the mapping file for changes so edits took effect
  without a restart — reasonable if profiles changed often, but they
  don't (every few months), so the polling complexity wasn't worth
  it. Simpler now: parse once at startup, restart to pick up an edit.
- **The original `sensor_group_mapping` logic didn't match reality.**
  It checked for device profile strings that never appeared in real
  traffic — every real message fell through to `"other"`. Replaced
  with an externally-editable JSON mapping instead of another hardcoded
  guess.

## Files

```
app/
  config.py      — env-var settings (Kafka, SASL, InfluxDB, retry tuning,
                   profile mapping path)
  observe.py      — structured JSON logging + Prometheus metrics
  schemas.py      — this service's own envelope + business-rule validation
  influxdb.py     — InfluxDB write layer + ProfileMapping (merged: one
                   real caller each)
  processor.py    — DeadLetterProducer + orchestration: validate ->
                   extract numeric fields -> build point -> write with
                   retry-then-DLQ (merged: dlq.py folded in)
  kafka_consumer.py — consumer loop, pattern-subscribe, manual commits
  main.py         — wiring, health/metrics servers, graceful shutdown
```

## Device profile mapping

`PROFILE_MAPPING_PATH` points at a JSON file:

```json
{
  "device_profile_mapping": { "Sensecap pH": "IOTHUB_AGRO", "...": "..." },
  "sensor_group_mapping": { "Sensecap pH": "soil", "...": "..." }
}
```

Unmapped profiles fall back to `"Other"`/`"other"` safely — nothing
crashes over a profile that hasn't been added yet, it just isn't
tagged usefully until it is. In Kubernetes this is a ConfigMap, mounted
into the pod; locally it's just a file you point the env var at
(`local-testing/device-profile-mapping.json` is a ready-made one for
this).

## Running locally

```bash
python3 -m venv venv && source venv/bin/activate
pip install -r requirements-dev.txt

export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export SOURCE_TOPIC_PATTERN=".*-topic"
export INFLUX_URL=http://localhost:8086 INFLUX_TOKEN=... INFLUX_ORG=...
export PROFILE_MAPPING_PATH=./local-testing/device-profile-mapping.json

python app/main.py
```

## Testing

```bash
pytest tests/ -v
```

Covers envelope validation, timestamp parsing (including the
nanosecond-precision case), numeric-field extraction, the profile
mapping (known/unknown profiles, load-once-not-hot-reloaded behavior),
`build_point`'s line-protocol output, and the retry-then-DLQ mechanism
against fake InfluxDB writes — including a regression test proving
success-path bookkeeping can never trigger a duplicate write.

## Known gaps / things worth revisiting

- `sensor_group_mapping` is still largely undecided/empty — everything
  currently falls back to `"other"` until the real mapping is filled
  in.
- No shared schema package yet — `schemas.py`'s envelope model is
  service-local, duplicated conceptually (not literally) with
  `router`'s and `sync-measurement`'s own validation.
