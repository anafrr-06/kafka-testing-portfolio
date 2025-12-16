/**
 * Metrics Collection Tests
 *
 * Tests for metrics and monitoring:
 * - Throughput tracking
 * - Latency measurement
 * - Consumer lag monitoring
 * - Error rate calculation
 */

const { MetricsCollector } = require('../../src/utils/metrics-collector');
const { MockKafkaBroker } = require('../../src/mock-kafka-server');

describe('Metrics Collector Tests', () => {
  let collector;

  beforeEach(() => {
    collector = new MetricsCollector();
  });

  describe('Producer Metrics', () => {
    test('should track messages produced', () => {
      collector.recordProduce('orders', 10, 1024, 5);
      collector.recordProduce('orders', 5, 512, 3);

      const stats = collector.getProducerStats();

      expect(stats.totalMessages).toBe(15);
      expect(stats.totalBytes).toBe(1536);
    });

    test('should track metrics by topic', () => {
      collector.recordProduce('orders', 10, 1000, 5);
      collector.recordProduce('payments', 5, 500, 3);
      collector.recordProduce('orders', 3, 300, 2);

      const stats = collector.getProducerStats();

      expect(stats.byTopic['orders'].count).toBe(13);
      expect(stats.byTopic['payments'].count).toBe(5);
    });

    test('should track produce errors', () => {
      collector.recordProduce('orders', 10, 1000, 5);
      collector.recordProduceError('orders');
      collector.recordProduceError('orders');

      const stats = collector.getProducerStats();

      expect(stats.errorCount).toBe(2);
      expect(stats.errorRate).toBeCloseTo(2 / 12, 2); // 2 errors / (10 + 2)
    });

    test('should calculate latency statistics', () => {
      // Record various latencies
      [10, 20, 15, 25, 5, 100, 8, 12, 18, 22].forEach(lat => {
        collector.recordProduce('orders', 1, 100, lat);
      });

      const stats = collector.getProducerStats();

      expect(stats.latency.min).toBe(5);
      expect(stats.latency.max).toBe(100);
      expect(stats.latency.avg).toBeCloseTo(23.5);
      expect(stats.latency.p50).toBeLessThanOrEqual(stats.latency.p95);
      expect(stats.latency.p95).toBeLessThanOrEqual(stats.latency.p99);
    });
  });

  describe('Consumer Metrics', () => {
    test('should track messages consumed', () => {
      collector.recordConsume('orders', 'group-1', 20, 2048, 10);
      collector.recordConsume('orders', 'group-1', 15, 1536, 8);

      const stats = collector.getConsumerStats();

      expect(stats.totalMessages).toBe(35);
      expect(stats.totalBytes).toBe(3584);
    });

    test('should track metrics by consumer group', () => {
      collector.recordConsume('orders', 'group-1', 10, 1000, 5);
      collector.recordConsume('orders', 'group-2', 20, 2000, 3);
      collector.recordConsume('orders', 'group-1', 5, 500, 2);

      const stats = collector.getConsumerStats();

      expect(stats.byGroup['group-1'].count).toBe(15);
      expect(stats.byGroup['group-2'].count).toBe(20);
    });

    test('should track consumer errors', () => {
      collector.recordConsume('orders', 'group-1', 10, 1000, 5);
      collector.recordConsumeError('orders', 'group-1');

      const stats = collector.getConsumerStats();

      expect(stats.errorCount).toBe(1);
    });
  });

  describe('Consumer Lag', () => {
    test('should track consumer lag', () => {
      collector.recordLag('group-1', 'orders', 100);
      collector.recordLag('group-2', 'orders', 50);

      const lagStats = collector.getLagStats();

      expect(lagStats['group-1'].lag).toBe(100);
      expect(lagStats['group-2'].lag).toBe(50);
    });

    test('should update lag with timestamp', () => {
      const before = Date.now();
      collector.recordLag('group-1', 'orders', 100);
      const after = Date.now();

      const lagStats = collector.getLagStats();

      expect(lagStats['group-1'].lagUpdatedAt).toBeGreaterThanOrEqual(before);
      expect(lagStats['group-1'].lagUpdatedAt).toBeLessThanOrEqual(after);
    });

    test('should calculate lag age', async () => {
      collector.recordLag('group-1', 'orders', 100);

      await new Promise(resolve => setTimeout(resolve, 50));

      const lagStats = collector.getLagStats();

      expect(lagStats['group-1'].ageMs).toBeGreaterThanOrEqual(50);
    });
  });

  describe('Throughput Calculation', () => {
    test('should calculate messages per second', async () => {
      // Record messages over time
      collector.recordProduce('orders', 100, 10000, 5);

      await new Promise(resolve => setTimeout(resolve, 100));

      const stats = collector.getProducerStats();

      // Should have some throughput (may vary due to timing)
      expect(stats.throughput.messagesPerSecond).toBeGreaterThan(0);
    });
  });

  describe('Summary Report', () => {
    test('should generate complete summary', () => {
      collector.recordProduce('orders', 100, 10000, 5);
      collector.recordConsume('orders', 'group-1', 80, 8000, 3);
      collector.recordLag('group-1', 'orders', 20);

      const summary = collector.getSummary();

      expect(summary).toHaveProperty('uptime');
      expect(summary).toHaveProperty('producer');
      expect(summary).toHaveProperty('consumer');
      expect(summary).toHaveProperty('lag');

      expect(summary.producer.totalMessages).toBe(100);
      expect(summary.consumer.totalMessages).toBe(80);
      expect(summary.lag['group-1'].lag).toBe(20);
    });

    test('should format uptime correctly', async () => {
      await new Promise(resolve => setTimeout(resolve, 100));

      const summary = collector.getSummary();

      expect(summary.uptime.formatted).toMatch(/^\d+s$/);
    });
  });

  describe('Prometheus Export', () => {
    test('should export metrics in Prometheus format', () => {
      collector.recordProduce('orders', 100, 10000, 5);
      collector.recordConsume('orders', 'group-1', 80, 8000, 3);
      collector.recordLag('group-1', 'orders', 20);

      const prometheus = collector.toPrometheusFormat();

      expect(prometheus).toContain('kafka_producer_messages_total 100');
      expect(prometheus).toContain('kafka_consumer_messages_total 80');
      expect(prometheus).toContain('kafka_consumer_lag{group="group-1"} 20');
    });

    test('should include latency percentiles', () => {
      [1, 2, 3, 4, 5, 6, 7, 8, 9, 100].forEach(lat => {
        collector.recordProduce('orders', 1, 100, lat);
      });

      const prometheus = collector.toPrometheusFormat();

      expect(prometheus).toContain('quantile="0.5"');
      expect(prometheus).toContain('quantile="0.95"');
      expect(prometheus).toContain('quantile="0.99"');
    });
  });

  describe('Reset Functionality', () => {
    test('should reset all metrics', () => {
      collector.recordProduce('orders', 100, 10000, 5);
      collector.recordConsume('orders', 'group-1', 80, 8000, 3);

      collector.reset();

      const summary = collector.getSummary();

      expect(summary.producer.totalMessages).toBe(0);
      expect(summary.consumer.totalMessages).toBe(0);
    });
  });
});

describe('Integration with MockKafkaBroker', () => {
  test('should collect metrics during produce/consume', () => {
    const broker = new MockKafkaBroker();
    const collector = new MetricsCollector();

    broker.createTopic('orders', 3);

    // Produce with metrics
    const produceStart = Date.now();
    for (let i = 0; i < 100; i++) {
      broker.produce('orders', {
        value: JSON.stringify({ orderId: i })
      });
    }
    const produceLatency = Date.now() - produceStart;
    collector.recordProduce('orders', 100, 5000, produceLatency);

    // Consume with metrics
    broker.createConsumerGroup('test');
    broker.subscribe('test', 'orders');

    const consumeStart = Date.now();
    const messages = broker.consume('test', 'orders', { maxMessages: 100 });
    const consumeLatency = Date.now() - consumeStart;
    collector.recordConsume('orders', 'test', messages.length, 5000, consumeLatency);

    // Record lag
    const lag = broker.getConsumerLag('test', 'orders');
    collector.recordLag('test', 'orders', lag);

    const summary = collector.getSummary();

    expect(summary.producer.totalMessages).toBe(100);
    expect(summary.consumer.totalMessages).toBe(100);
    expect(summary.lag['test'].lag).toBe(0); // All consumed

    broker.reset();
  });
});
