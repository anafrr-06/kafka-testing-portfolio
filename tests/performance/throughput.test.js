/**
 * Performance Tests
 *
 * Tests for Kafka performance characteristics:
 * - Throughput (messages per second)
 * - Latency (produce/consume time)
 * - Batch performance
 * - Consumer lag monitoring
 * - Resource usage
 */

const { MockKafkaBroker } = require('../../src/mock-kafka-server');
const { OrderProducer } = require('../../src/producers/order-producer');
const { OrderConsumer } = require('../../src/consumers/order-consumer');

describe('Kafka Performance Tests', () => {
  let broker;

  beforeEach(() => {
    broker = new MockKafkaBroker();
  });

  afterEach(() => {
    broker.reset();
  });

  describe('Producer Throughput', () => {
    test('should handle 1000 messages in under 1 second', () => {
      broker.createTopic('perf-test', 6);

      const startTime = Date.now();
      const messageCount = 1000;

      for (let i = 0; i < messageCount; i++) {
        broker.produce('perf-test', {
          key: `key-${i}`,
          value: JSON.stringify({ orderId: `ORD-${i}`, data: 'x'.repeat(100) })
        });
      }

      const duration = Date.now() - startTime;
      const throughput = (messageCount / duration) * 1000;

      console.log(`Producer throughput: ${throughput.toFixed(0)} msgs/sec`);
      console.log(`Duration: ${duration}ms for ${messageCount} messages`);

      expect(duration).toBeLessThan(1000);
      expect(throughput).toBeGreaterThan(1000);
    });

    test('should handle 10000 messages with consistent performance', () => {
      broker.createTopic('perf-test', 6);

      const messageCount = 10000;
      const batchSize = 1000;
      const batchTimes = [];

      for (let batch = 0; batch < messageCount / batchSize; batch++) {
        const batchStart = Date.now();

        for (let i = 0; i < batchSize; i++) {
          broker.produce('perf-test', {
            value: JSON.stringify({ id: `${batch}-${i}` })
          });
        }

        batchTimes.push(Date.now() - batchStart);
      }

      const avgBatchTime = batchTimes.reduce((a, b) => a + b, 0) / batchTimes.length;
      const maxBatchTime = Math.max(...batchTimes);
      const minBatchTime = Math.min(...batchTimes);

      console.log(`Average batch time: ${avgBatchTime.toFixed(2)}ms`);
      console.log(`Min/Max: ${minBatchTime}ms / ${maxBatchTime}ms`);

      // Performance should be consistent (max not more than 5x average for CI variability)
      expect(maxBatchTime).toBeLessThan(avgBatchTime * 5);
    });

    test('should measure per-partition distribution', () => {
      broker.createTopic('partition-test', 6);
      const messageCount = 1200;
      const partitionCounts = {};

      for (let i = 0; i < messageCount; i++) {
        const result = broker.produce('partition-test', {
          key: `customer-${i % 100}`, // 100 different customers
          value: JSON.stringify({ id: i })
        });

        const partition = result[0].partition;
        partitionCounts[partition] = (partitionCounts[partition] || 0) + 1;
      }

      console.log('Partition distribution:', partitionCounts);

      // Each partition should have some messages
      const partitions = Object.keys(partitionCounts);
      expect(partitions.length).toBeGreaterThan(1);

      // Distribution should be somewhat balanced (no partition should have > 50%)
      const maxCount = Math.max(...Object.values(partitionCounts));
      expect(maxCount).toBeLessThan(messageCount * 0.5);
    });
  });

  describe('Consumer Throughput', () => {
    test('should consume 1000 messages in under 500ms', async () => {
      broker.createTopic('consume-test', 3);

      // Produce messages
      for (let i = 0; i < 1000; i++) {
        broker.produce('consume-test', {
          value: JSON.stringify({ id: i })
        });
      }

      broker.createConsumerGroup('test-group');
      broker.subscribe('test-group', 'consume-test');

      const startTime = Date.now();
      let consumedCount = 0;

      while (consumedCount < 1000) {
        const messages = broker.consume('test-group', 'consume-test', { maxMessages: 100 });
        consumedCount += messages.length;
        if (messages.length === 0) break;
      }

      const duration = Date.now() - startTime;
      const throughput = (consumedCount / duration) * 1000;

      console.log(`Consumer throughput: ${throughput.toFixed(0)} msgs/sec`);
      console.log(`Consumed ${consumedCount} messages in ${duration}ms`);

      expect(duration).toBeLessThan(500);
      expect(consumedCount).toBe(1000);
    });

    test('should measure batch size impact on consumption', async () => {
      broker.createTopic('batch-test', 3);

      // Produce 1000 messages
      for (let i = 0; i < 1000; i++) {
        broker.produce('batch-test', { value: JSON.stringify({ id: i }) });
      }

      const batchSizes = [10, 50, 100, 500];
      const results = [];

      for (const batchSize of batchSizes) {
        broker.createConsumerGroup(`group-${batchSize}`);
        broker.subscribe(`group-${batchSize}`, 'batch-test');

        const startTime = Date.now();
        let consumed = 0;
        let iterations = 0;

        while (consumed < 1000) {
          const messages = broker.consume(`group-${batchSize}`, 'batch-test', {
            maxMessages: batchSize
          });
          consumed += messages.length;
          iterations++;
          if (messages.length === 0) break;
        }

        const duration = Date.now() - startTime;
        results.push({
          batchSize,
          duration,
          iterations,
          throughput: (consumed / duration) * 1000
        });
      }

      console.log('\nBatch size performance:');
      results.forEach(r => {
        console.log(`  Batch ${r.batchSize}: ${r.duration}ms, ${r.iterations} iterations, ${r.throughput.toFixed(0)} msg/s`);
      });

      // Larger batches should generally be more efficient (fewer iterations)
      expect(results[3].iterations).toBeLessThan(results[0].iterations);
    });
  });

  describe('End-to-End Latency', () => {
    test('should measure produce-to-consume latency', async () => {
      const producer = new OrderProducer(broker);
      const consumer = new OrderConsumer(broker);

      await producer.initialize();
      await consumer.initialize();

      const latencies = [];
      const messageCount = 100;

      // Track when messages were produced
      const produceTimestamps = new Map();

      consumer.on('ORDER_CREATED', (event, message) => {
        const produceTime = produceTimestamps.get(message.messageId);
        if (produceTime) {
          latencies.push(Date.now() - produceTime);
        }
      });

      // Produce messages
      for (let i = 0; i < messageCount; i++) {
        const beforeProduce = Date.now();
        const result = producer.produceOrderCreated({
          customerId: `CUST-${i}`,
          items: [{ productId: 'P1', quantity: 1, price: 10 }],
          totalAmount: 10
        });
        produceTimestamps.set(result[0].messageId, beforeProduce);
      }

      // Consume all messages
      await consumer.consume({ maxMessages: messageCount });

      const avgLatency = latencies.reduce((a, b) => a + b, 0) / latencies.length;
      const maxLatency = Math.max(...latencies);
      const minLatency = Math.min(...latencies);

      console.log(`\nEnd-to-end latency (${messageCount} messages):`);
      console.log(`  Average: ${avgLatency.toFixed(2)}ms`);
      console.log(`  Min/Max: ${minLatency}ms / ${maxLatency}ms`);

      expect(avgLatency).toBeLessThan(50); // Should be fast for mock
    });
  });

  describe('Consumer Lag Monitoring', () => {
    test('should track consumer lag accurately', () => {
      broker.createTopic('lag-test', 3);
      broker.createConsumerGroup('lag-group');
      broker.subscribe('lag-group', 'lag-test');

      // Produce 100 messages
      for (let i = 0; i < 100; i++) {
        broker.produce('lag-test', { value: JSON.stringify({ id: i }) });
      }

      // Initial lag should be 100
      let lag = broker.getConsumerLag('lag-group', 'lag-test');
      expect(lag).toBe(100);

      // Consume 30 messages
      broker.consume('lag-group', 'lag-test', { maxMessages: 30 });

      // Lag should be 70
      lag = broker.getConsumerLag('lag-group', 'lag-test');
      expect(lag).toBe(70);

      // Produce 20 more
      for (let i = 0; i < 20; i++) {
        broker.produce('lag-test', { value: JSON.stringify({ id: 100 + i }) });
      }

      // Lag should be 90
      lag = broker.getConsumerLag('lag-group', 'lag-test');
      expect(lag).toBe(90);
    });

    test('should track lag across multiple consumer groups', () => {
      broker.createTopic('multi-lag', 2);

      // Create two consumer groups
      broker.createConsumerGroup('fast-group');
      broker.createConsumerGroup('slow-group');
      broker.subscribe('fast-group', 'multi-lag');
      broker.subscribe('slow-group', 'multi-lag');

      // Produce 50 messages
      for (let i = 0; i < 50; i++) {
        broker.produce('multi-lag', { value: JSON.stringify({ id: i }) });
      }

      // Fast group consumes all
      while (broker.getConsumerLag('fast-group', 'multi-lag') > 0) {
        broker.consume('fast-group', 'multi-lag', { maxMessages: 100 });
      }

      // Slow group consumes only 10
      broker.consume('slow-group', 'multi-lag', { maxMessages: 10 });

      expect(broker.getConsumerLag('fast-group', 'multi-lag')).toBe(0);
      expect(broker.getConsumerLag('slow-group', 'multi-lag')).toBe(40);
    });
  });

  describe('Memory and Resource Usage', () => {
    test('should handle large message payloads', () => {
      broker.createTopic('large-msg', 1);

      const largePayload = {
        data: 'x'.repeat(100000), // 100KB payload
        metadata: { created: new Date().toISOString() }
      };

      const startHeap = process.memoryUsage().heapUsed;

      for (let i = 0; i < 100; i++) {
        broker.produce('large-msg', {
          value: JSON.stringify({ ...largePayload, id: i })
        });
      }

      const endHeap = process.memoryUsage().heapUsed;
      const heapGrowth = (endHeap - startHeap) / 1024 / 1024;

      console.log(`\nMemory for 100 x 100KB messages: ${heapGrowth.toFixed(2)}MB`);

      // Should handle without excessive memory growth
      expect(heapGrowth).toBeLessThan(50); // Less than 50MB growth
    });

    test('should measure topic metadata performance', () => {
      // Create many topics
      const topicCount = 100;

      const startTime = Date.now();
      for (let i = 0; i < topicCount; i++) {
        broker.createTopic(`topic-${i}`, 3);
      }
      const createTime = Date.now() - startTime;

      // List all topics
      const listStart = Date.now();
      const topics = broker.listTopics();
      const listTime = Date.now() - listStart;

      // Get metadata for each
      const metaStart = Date.now();
      topics.forEach(topic => broker.getTopicMetadata(topic));
      const metaTime = Date.now() - metaStart;

      console.log(`\nTopic operations (${topicCount} topics):`);
      console.log(`  Create: ${createTime}ms`);
      console.log(`  List: ${listTime}ms`);
      console.log(`  Get metadata: ${metaTime}ms`);

      expect(createTime).toBeLessThan(1000);
      expect(listTime).toBeLessThan(100);
      expect(metaTime).toBeLessThan(100);
    });
  });

  describe('Concurrent Operations', () => {
    test('should handle concurrent producers', async () => {
      broker.createTopic('concurrent', 6);

      const producerCount = 10;
      const messagesPerProducer = 100;
      const promises = [];

      const startTime = Date.now();

      for (let p = 0; p < producerCount; p++) {
        promises.push(
          new Promise(resolve => {
            for (let m = 0; m < messagesPerProducer; m++) {
              broker.produce('concurrent', {
                key: `producer-${p}`,
                value: JSON.stringify({ producer: p, message: m })
              });
            }
            resolve();
          })
        );
      }

      await Promise.all(promises);
      const duration = Date.now() - startTime;

      const metadata = broker.getTopicMetadata('concurrent');
      const totalMessages = producerCount * messagesPerProducer;

      console.log(`\nConcurrent producers: ${producerCount}`);
      console.log(`Total messages: ${totalMessages}`);
      console.log(`Duration: ${duration}ms`);
      console.log(`Throughput: ${((totalMessages / duration) * 1000).toFixed(0)} msg/s`);

      expect(metadata.messageCount).toBe(totalMessages);
    });
  });
});
