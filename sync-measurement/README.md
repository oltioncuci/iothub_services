# sync-measurement

Consumes general sensor uplinks from tenant Kafka topics, enriches each
reading against Postgres (which sensor does this key belong to?), and
writes rows into `SensorMeasurement`.

## What it does

1. Pattern-subscribes to tenant topics (e.g. `.*-topic`) via a shared,
   stable Kafka consumer group — new tenants get picked up automatically,
   no redeploy needed.
2. Parses and validates each message's envelope (`time`, `deviceInfo`,
   `object`). Malformed messages are logged and skipped, not fatal to
   the consumer loop.
3. Looks up the device's sensors in Postgres (`Device` → `Sensor` →
   `SensorType`), matching `object`'s keys against sensor
   name/code (case/whitespace-normalized). Results are cached per
   `devEui` with a TTL, so this isn't a DB round trip on every message.
4. Cleans a couple of known fields (`alarm` → 0/1, `battery` strips `%`)
   and inserts all matched readings for the message in a single
   multi-row `INSERT`.
5. Commits the Kafka offset only after the message is fully handled —
   never on a timer, never before the DB write.

## Key decisions

- **Sequential processing, not concurrent.** At this service's real
  volume (roughly 1 msg/sec/tenant), tracking in-flight offsets across
  concurrent tasks is real complexity this throughput doesn't justify.
  A crash mid-message never advances the committed offset.
- **No deduplication.** Originally built with a `deduplicationid`
  column + unique index on `SensorMeasurement`, removed deliberately —
  the tradeoff is that a redelivered message (consumer restart before
  commit, a rebalance) will insert its readings again as duplicate
  rows. This was a conscious call given the message shape and how the
  team wanted to operate it, not an oversight.
- **Nanosecond-precision timestamps** from the network server are
  truncated to microsecond precision before parsing — Python's
  `datetime` only supports 6 digits, and different environments handle
  the overflow inconsistently. The truncation is a no-op for shorter
  timestamps, so it's safe regardless of source.
- **Sensor lookup only, not full envelope validation.** This service
  trusts the router's envelope-level checks (`tenantName`, `devEui`
  presence) and focuses its own validation on what it actually needs:
  matching `object`'s keys against known sensors.

## Files

```
app/
  config.py          — env-var settings
  observe.py          — structured JSON logging + Prometheus metrics
  db.py               — connection pool, get_sensors, insert_measurements
  processor.py        — parsing/cleaning + SensorLookupCache + orchestration
  kafka_consumer.py   — consumer loop, manual commits
  main.py             — wiring, graceful shutdown, health/metrics servers
```

## Running locally

```bash
python3 -m venv venv && source venv/bin/activate
pip install -r requirements-dev.txt

export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export KAFKA_TOPIC_PATTERN=".*-topic"
export KAFKA_USERNAME=... KAFKA_PASSWORD=...
export PG_HOST=localhost PG_DATABASE=agrodb PG_USER=agro PG_PASSWORD=...

python app/main.py
```

For local testing without a real cluster, `docker-compose.test.yml` +
`sql/000_test_schema.sql` (a throwaway schema mirroring
`Device`/`Sensor`/`SensorType`/`SensorMeasurement`, seeded with the
sample payload devices from this project) bring up a PLAINTEXT Kafka +
Postgres, and `scripts/produce_test_message.py` sends test messages
(normal, duplicate-id, ignored-device, malformed-for-DLQ). Full
step-by-step in `TESTING.md`.

## Testing

```bash
pytest tests/ -v
```

Pure-function unit tests — parsing, cleaning, `SensorLookupCache` TTL
behavior, `process_message`'s outcome branching against a fake DB. No
Kafka or Postgres needed.

## Known gaps / things worth revisiting

- `sql/001_add_dedup_column.sql` (the `deduplicationid` column/unique
  index) predates the dedup removal — it's harmless to leave in place
  (nothing writes to it now) or can be dropped if you want the schema
  to reflect reality.
- No shared schema package yet — validation logic here is
  service-local, not shared with `router`/`sync-influx`.
