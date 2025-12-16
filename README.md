# Kafka Testing Portfolio

Comprehensive Kafka/message queue testing suite demonstrating event-driven architecture testing patterns with 153+ tests.

## Features

- **Mock Kafka Broker** - Full-featured mock for testing without infrastructure
- **Multiple Producers** - Orders, Payments, Inventory, User events
- **Advanced Consumers** - Consumer groups, Saga coordination, Payment state machines
- **Schema Validation** - JSON Schema registry with evolution testing
- **Message Patterns** - Retry handling, filtering, exactly-once semantics
- **Performance Testing** - Throughput, latency, consumer lag monitoring
- **Metrics Collection** - Prometheus-compatible metrics export

## Project Structure

```
kafka-testing-portfolio/
├── src/
│   ├── mock-kafka-server.js       # Mock Kafka broker
│   ├── producers/
│   │   ├── order-producer.js      # Order events
│   │   ├── payment-producer.js    # Payment lifecycle events
│   │   ├── inventory-producer.js  # Stock management events
│   │   └── user-producer.js       # User activity & GDPR events
│   ├── consumers/
│   │   ├── order-consumer.js      # Basic order processing
│   │   ├── payment-consumer.js    # Idempotent payment processing
│   │   └── saga-coordinator.js    # Distributed transaction coordination
│   └── utils/
│       ├── retry-handler.js       # Exponential backoff & DLQ
│       ├── message-filter.js      # Content-based routing
│       └── metrics-collector.js   # Throughput & latency metrics
├── tests/
│   ├── integration/               # 100+ integration tests
│   ├── schema/                    # Schema validation tests
│   └── performance/               # Throughput & latency tests
└── .github/workflows/             # CI/CD pipeline
```

## Test Categories

### Integration Tests (100+)
- **Producer Tests** - Message production, partitioning, batching, DLQ
- **Consumer Tests** - Groups, offset management, event handlers
- **Payment Flow** - Full payment lifecycle, idempotency, state machines
- **Saga Pattern** - Multi-step workflows, compensation, rollback
- **Retry & DLQ** - Exponential backoff, max retries, dead letter queues
- **Message Filtering** - Event type, header, content, range filters
- **Exactly-Once** - Deduplication, idempotency keys, transactions
- **Ordering** - Partition ordering, key-based ordering, reordering buffers
- **Metrics** - Throughput tracking, latency percentiles, lag monitoring

### Schema Validation Tests (23)
- Schema registration and versioning
- Required field and type validation
- Pattern matching and range constraints
- Nested object and array validation
- Schema evolution compatibility

### Performance Tests (14)
- Producer throughput (messages/second)
- Consumer throughput and batch optimization
- End-to-end latency measurement
- Consumer lag monitoring
- Concurrent producer handling
- Memory usage profiling

## Key Concepts Demonstrated

### Kafka Fundamentals
- **Topics & Partitions** - Message distribution and parallel processing
- **Consumer Groups** - Load balancing and fault tolerance
- **Offsets** - At-least-once and exactly-once processing
- **Keys** - Partition assignment and message ordering

### Enterprise Patterns
- **Saga Pattern** - Distributed transactions with compensation
- **Event Sourcing** - Event structure and ordering validation
- **CQRS** - Separate read/write event streams
- **Dead Letter Queues** - Poison message handling

### Testing Patterns
- **Idempotent Processing** - Duplicate detection and handling
- **State Machine Testing** - Payment lifecycle transitions
- **Chaos Testing** - Out-of-order message handling
- **Performance Baselines** - Throughput and latency thresholds

## Running Tests

```bash
# Install dependencies
npm install

# Run all tests
npm test

# Run specific test suites
npm run test:integration    # Integration tests
npm run test:schema         # Schema validation
npm run test:performance    # Performance tests

# Run with coverage
npm test -- --coverage
```

## Sample Output

```
Producer throughput: 15,000+ msgs/sec
Consumer throughput: 20,000+ msgs/sec
End-to-end latency: <5ms average
Test coverage: 84%+
```

## Metrics Export

```javascript
const { MetricsCollector } = require('./src/utils/metrics-collector');
const collector = new MetricsCollector();

// Record metrics
collector.recordProduce('orders', 100, 10000, 5);
collector.recordConsume('orders', 'group-1', 100, 10000, 3);

// Export Prometheus format
console.log(collector.toPrometheusFormat());
// kafka_producer_messages_total 100
// kafka_consumer_messages_total 100
// kafka_producer_latency_ms{quantile="0.95"} 5
```

## Technologies

- **Jest** - Testing framework
- **AJV** - JSON Schema validation
- **Node.js** - Runtime environment
- **GitHub Actions** - CI/CD

## CI/CD

GitHub Actions workflow runs on every push:
- Integration tests (Node 18.x, 20.x)
- Schema validation tests
- Performance tests
- Coverage reporting
