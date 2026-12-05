# Kafka Testing Portfolio

Test design for event-driven services built on Kafka concepts: producers, consumer groups, offsets, partition ordering, retries/DLQ, idempotency, sagas and schema validation. 153 Jest tests.

> **Scope, stated plainly:** there is no real Kafka in this repo. The tests run against `src/mock-kafka-server.js`, a hand-written in-memory broker double (topics, partitions, key hashing, consumer groups, offsets, lag, a small schema registry). The value here is the test design — what to assert about an event-driven system and how — which is broker-agnostic. Performance figures measure the in-memory double, not Kafka, and must not be read as broker benchmarks.

## Test suites

| Suite | Tests | What it covers |
|-------|-------|----------------|
| `tests/integration` | 122 | Producers (partitioning, batching, DLQ), consumers (groups, offset commit/seek, lag), payment state machine with idempotency, saga with compensation, retry with exponential backoff, content/header filtering, exactly-once deduplication, per-key ordering and reordering buffers, metrics |
| `tests/schema` | 20 | Schema registration and versioning, required fields and types, patterns and ranges, nested objects and arrays, compatibility on evolution (AJV) |
| `tests/performance` | 11 | Relative checks on the double: throughput thresholds, batch-size comparison, latency percentiles, lag under load, concurrent producers |

Results of the last local run (Node 24): 11 suites, 153 passed; line coverage of `src/` 84 %.

## Structure

```
src/
├── mock-kafka-server.js     # In-memory broker double
├── producers/               # order, payment, inventory, user (incl. GDPR events)
├── consumers/               # order consumer, idempotent payment consumer, saga coordinator
└── utils/                   # retry handler + DLQ, message filter, metrics collector (Prometheus text format)
tests/
├── integration/
├── schema/
└── performance/
```

## Running

```bash
npm install
npm test                    # all suites, with coverage
npm run test:integration
npm run test:schema
npm run test:performance
```

## Moving to a real broker

Producers and consumers talk to the broker through a small surface (`produce`, `subscribe`, `consume`, `commitOffset`, `seek`, `getConsumerLag`). Pointing the same tests at a real cluster means implementing that surface over a client such as kafkajs and starting Kafka with Testcontainers or Docker Compose. That adapter is not part of this repo.

## Metrics export

```javascript
const { MetricsCollector } = require('./src/utils/metrics-collector');
const collector = new MetricsCollector();
collector.recordProduce('orders', 100, 10000, 5);
collector.recordConsume('orders', 'group-1', 100, 10000, 3);
console.log(collector.toPrometheusFormat());
```

## Tech

Node.js, Jest, AJV. `.github/workflows/kafka-tests.yml` is an example CI configuration (Node 18/20 matrix).

## License

MIT, see [LICENSE](LICENSE).

---

**Ana Flavia Roca Rojas** — SDET · AI & Data Quality
[github.com/anafrr-06](https://github.com/anafrr-06)
