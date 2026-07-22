# router

Consumes the raw ChirpStack uplink topic and fans each message out to a
per-tenant Kafka topic, based on `deviceInfo.tenantName`. The one shared
entry point every downstream consumer (`sync-measurement`, `sync-waste`,
`sync-parking`, `sync-influx`) reads from.

## What it does

1. Consumes the single source topic (stable, shared Kafka consumer
   group; manual offset commits, not a timer).
2. Validates the ChirpStack **envelope only** — `time`, `deviceInfo`
   (with `tenantName` and `devEui` required), and an opaque `object`
   dict. Doesn't look at what's *inside* `object` — that's each
   downstream consumer's own job.
3. Routes to `{tenantName.lower()}-topic`, using an idempotent producer
   (`enable_idempotence=True`) so a producer-level retry can't silently
   write the same message twice.
4. On a send failure, retries with exponential backoff
   (`MAX_SEND_RETRIES`, `RETRY_BACKOFF_BASE_S`) before giving up and
   routing to `raw-ingest-dlq`. On an envelope validation failure, skips
   retry entirely and DLQs immediately — retrying a malformed message
   can never succeed.
5. DLQ envelopes carry structured, queryable `reason` (a list of
   `{loc, type, msg}` dicts for validation failures; a plain string for
   send failures), plus the original topic/partition/offset and the raw
   payload — not a stringified blob.

## Key decisions

- **`tenantName` and `devEui` are both required at the envelope level.**
  `tenantName` because routing itself depends on it. `devEui` because
  it's device *identification*, not use-case business content — every
  device has one regardless of what kind of sensor it is, unlike
  `object`'s contents (which genuinely vary per use case) — and
  practically every downstream consumer needs it, so checking it once
  here beats every consumer independently discovering the same defect.
- **Success-path bookkeeping is structurally isolated from the retry
  logic**, using `try`/`except`/`else`. A real bug here once caused a
  successfully-sent message to be mistaken for a failure (an
  `AttributeError` in the post-send logging line got caught by the same
  `except` meant for send failures) and resent — `else` guarantees that
  class of bug can't happen again, since code in `else` only runs when
  the `try` raised nothing, and its own exceptions are never caught by
  the `except` above it.
- **Sequential processing, not concurrent** — same reasoning as the
  other services: correctness (in-order offset commits) over
  throughput this volume doesn't need.

## Files

```
app/
  config.py     — env-var settings (Kafka, SASL, DLQ topic, retry tuning)
  schemas.py     — Pydantic envelope validation + destination_topic()
  processor.py   — DeadLetterProducer + Router: consume, validate,
                   retry-then-DLQ, fan-out (merged: dlq.py folded in,
                   one caller)
  observe.py     — structured JSON logging + Prometheus metrics
  main.py        — wiring, health/metrics servers, graceful shutdown
```

(Some earlier snapshots of this service had `dlq.py` as a separate
file — it was merged into `processor.py`'s equivalent module once it
became clear `Router`/`Processor` was its only real caller.)

## Running locally

```bash
python3 -m venv venv && source venv/bin/activate
pip install -r requirements-dev.txt

export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export SOURCE_TOPIC=modelinputchannel
export KAFKA_USER_CON=... KAFKA_PW_CON=...
export KAFKA_USER_PRO=... KAFKA_PW_PRO=...

python app/main.py
```

`docker-compose.test.yml` + `scripts/produce_test_message.py` bring up
a local PLAINTEXT Kafka and send test messages (valid, different
tenants, missing-tenant, malformed JSON). Full walkthrough in
`TESTING.md`.

## Testing

```bash
pytest tests/ -v
```

Covers envelope validation (valid/missing-tenant/missing-devEui/
malformed JSON), `destination_topic()`, the DLQ envelope shape, and —
critically — the retry-then-DLQ mechanism itself against fake
producers: one that fails N times then succeeds, one that never
succeeds, and a regression test proving success-path bookkeeping can
never trigger a duplicate resend.

## Known gaps / things worth revisiting

- No shared schema package yet — `schemas.py`'s envelope model is
  service-local. It's written to become the shared contract once that
  package exists.
- SASL credentials are required in production (`SASL_SSL` +
  `SCRAM-SHA-256` by default) — confirm they're actually wired in
  before this reaches a real cluster, since local testing intentionally
  runs without them.
