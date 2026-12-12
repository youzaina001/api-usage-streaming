# API usage streaming with Kafka and PostgreSQL

How do you restart a consumer without counting the same API call twice? I store the accepted events, the outcome of every delivery and the next Kafka offset in one PostgreSQL transaction. The database is the checkpoint for a single Kafka partition.

[See the six deliveries](https://youzaina.fr/#run-streaming) · [Inspect the synthetic fixture](src/usage_stream/fixtures/deliveries.json) · [Compare both crash points](docs/operations.md#crash-during-the-first-batch)

**Expected first run** · 3 accepted, 1 duplicate, 1 conflict, 1 invalid. The next offset is 6. The first valid delivery for an ID determines usage. The other deliveries still need a recorded outcome so that a restart can skip them safely.

| Measured on one machine | Result |
| --- | ---: |
| Consume 50,000 events to the high watermark, batch 1,000 | 2,004 events/s |
| Validate and publish 100,000 rows to Kafka only | 49,680 rows/s |
| Process 2,000 events, including restart after the first commit | 1.73 s vs 1.38 s uninterrupted |

The numbers come from an opt-in suite and never gate CI. [Performance](docs/performance.md) has the method, the full table, and the chart.

## Run the local demo

From the repository root, with Docker Compose and uv installed:

```bash
uv sync --locked
docker compose --env-file /dev/null -p api-usage-demo up -d --wait
uv run --locked usage-stream setup
uv run --locked usage-stream publish-fixture
uv run --locked usage-stream consume --until-high-watermark --timeout-seconds 30
uv run --locked usage-stream status --recent 6
```

Kafka can take a moment to accept requests after the container starts. If setup reports a broker error during startup, rerun setup once Kafka is ready. Setup preserves a matching checkpoint when run again.

On a fresh topic, the last command shows exactly which deliveries reached PostgreSQL.

```text
Next offset 6, high watermark 6, lag 0
Offset 0  accepted
Offset 1  accepted
Offset 2  duplicate
Offset 3  conflict  changed_event
Offset 4  invalid  invalid_tokens
Offset 5  accepted
```

Offset 2 represents the same instant as offset 0. Offset 3 changes the input tokens from 10 to 11, so the first value still counts. Offset 4 cannot reserve the event ID with a negative input count. Offset 5 supplies a valid count and belongs to the previous UTC day.

Query both views as the reporting login.

```bash
docker compose --env-file /dev/null -p api-usage-demo exec -T \
  -e PGPASSWORD=usage-reporting-local postgres \
  psql -h 127.0.0.1 -U reporting_reader -d usage -v ON_ERROR_STOP=1 <<'SQL'
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SELECT * FROM reporting.daily_usage ORDER BY usage_day;
SELECT * FROM reporting.delivery_reconciliation;
COMMIT;
SQL
```

| UTC day | Requests | Input tokens | Output tokens |
| --- | ---: | ---: | ---: |
| 2026-11-21 | 1 | 5 | 1 |
| 2026-11-22 | 2 | 30 | 6 |

Run `uv run --locked usage-stream status` to check the checkpoint. Repeating the consume command without publishing again leaves both views unchanged. [Operations](docs/operations.md#rerun-the-fixture) covers reruns and uncertain publication.

Stop the demo after checking the results:

```bash
docker compose --env-file /dev/null -p api-usage-demo stop
```

## Guarantees

- Each batch commits its facts, delivery outcomes, and next offset in one PostgreSQL transaction. A consumer killed before the commit leaves the old offset and no rows from that batch; one killed after it resumes after that batch.
- The checkpoint is bound to the Kafka topic ID and partition. A missing topic, a different topic ID or an offset outside the broker’s low and high watermarks stops the command with exit 3. These checks cannot detect every change to retained records.
- The first valid delivery for an event ID wins. Exact repeats become duplicates and changed values become conflicts.
- Two workers that fetched from the same offset cannot both commit: the second exits 4 without writing.
- Backfill validates the whole archive and its manifest before it publishes any record.

## Documentation

| Page | Contents |
| --- | --- |
| [Command reference](docs/cli.md) | Global options, the five commands, and exit codes |
| [Operations](docs/operations.md) | Recovery rules, clean reruns, dated backfill, and rebuilds |
| [Testing and CI](docs/testing.md) | Lint, types, unit and integration suites, and the CI jobs |
| [Performance](docs/performance.md) | Measurement method, results, and the throughput chart |
| [Decisions](docs/decisions/) | ADR 0001 recovery and backfill, ADR 0002 performance measurements, ADR 0003 leader propagation retry |
