# Kafka Testing Portfolio

Comprehensive Kafka/message queue testing suite demonstrating event-driven architecture testing patterns.

## Features

- **Mock Kafka Broker** - Full-featured mock for testing without infrastructure
- **Producer Testing** - Message production, partitioning, headers, batching
- **Consumer Testing** - Consumer groups, offset management, event handlers
- **Schema Validation** - JSON Schema registry and message validation
- **Performance Testing** - Throughput, latency, consumer lag monitoring

## Project Structure

```
kafka-testing-portfolio/
├── src/
│   ├── mock-kafka-server.js    # Mock Kafka broker implementation
│   ├── producers/
│   │   └── order-producer.js   # Order event producer
│   └── consumers/
│       └── order-consumer.js   # Order event consumer
├── tests/
│   ├── integration/            # Producer/Consumer integration tests
│   ├── schema/                 # Schema validation tests
│   └── performance/            # Throughput and latency tests
└── .github/workflows/          # CI/CD pipeline
```

## Test Categories

### Integration Tests
- Topic management (create, delete, metadata)
- Message production with key-based partitioning
- Event type handling (ORDER_CREATED, ORDER_UPDATED, etc.)
- Consumer group behavior
- Dead Letter Queue (DLQ) handling
- Offset management and seeking

### Schema Validation Tests
- Schema registration and versioning
- Required field validation
- Type validation (string, number, array)
- Pattern matching (email, order ID formats)
- Nested object validation
- Schema evolution compatibility

### Performance Tests
- Producer throughput (messages/second)
- Consumer throughput
- End-to-end latency
- Batch size optimization
- Consumer lag monitoring
- Concurrent producer handling

## Running Tests

```bash
# Install dependencies
npm install

# Run all tests
npm test

# Run specific test suites
npm run test:integration
npm run test:schema
npm run test:performance

# Run with coverage
npm test -- --coverage
```

## Key Concepts Demonstrated

### Kafka Fundamentals
- **Topics** - Logical channels for messages
- **Partitions** - Parallel processing units within topics
- **Consumer Groups** - Coordinated consumers for load balancing
- **Offsets** - Message position tracking for exactly-once processing

### Testing Patterns
- **Event sourcing validation** - Verify event structure and ordering
- **Schema registry testing** - Ensure backward compatibility
- **Consumer lag monitoring** - Detect processing bottlenecks
- **Dead letter queue testing** - Validate error handling

## Sample Test Output

```
Producer throughput: 15000 msgs/sec
Consumer throughput: 20000 msgs/sec
End-to-end latency: 2.5ms average
Partition distribution: balanced across 6 partitions
```

## Technologies

- **Jest** - Testing framework
- **AJV** - JSON Schema validation
- **Node.js** - Runtime environment

## CI/CD

GitHub Actions workflow runs on every push:
- Integration tests
- Schema validation tests
- Performance tests
- Coverage reporting
