/**
 * Consumer Integration Tests
 *
 * Tests for Kafka consumer functionality including:
 * - Message consumption
 * - Consumer groups
 * - Offset management
 * - Event handling
 * - Error recovery
 */

const { MockKafkaBroker } = require('../../src/mock-kafka-server');
const { OrderProducer } = require('../../src/producers/order-producer');
const { OrderConsumer } = require('../../src/consumers/order-consumer');

describe('Order Consumer Integration Tests', () => {
  let broker;
  let producer;
  let consumer;

  beforeEach(async () => {
    broker = new MockKafkaBroker();
    producer = new OrderProducer(broker);
    consumer = new OrderConsumer(broker);

    await producer.initialize();
    await consumer.initialize();
  });

  afterEach(() => {
    consumer.stop();
    consumer.reset();
    broker.reset();
  });

  describe('Basic Consumption', () => {
    test('should consume messages from topic', async () => {
      // Produce messages
      producer.produceOrderCreated({
        customerId: 'CUST-001',
        items: [{ productId: 'P1', quantity: 1, price: 10 }],
        totalAmount: 10
      });

      // Consume
      const results = await consumer.consume();

      expect(results).toHaveLength(1);
      expect(results[0].message.topic).toBe('orders');
    });

    test('should process multiple messages', async () => {
      // Produce 5 messages
      for (let i = 0; i < 5; i++) {
        producer.produceOrderCreated({
          customerId: `CUST-${i}`,
          items: [],
          totalAmount: i * 10
        });
      }

      const results = await consumer.consume({ maxMessages: 10 });

      expect(results).toHaveLength(5);
    });

    test('should not re-consume already consumed messages', async () => {
      producer.produceOrderCreated({
        customerId: 'CUST-001',
        items: [],
        totalAmount: 100
      });

      // First consumption
      const results1 = await consumer.consume();
      expect(results1).toHaveLength(1);

      // Second consumption - should be empty
      const results2 = await consumer.consume();
      expect(results2).toHaveLength(0);
    });
  });

  describe('Event Handlers', () => {
    test('should call registered handler for event type', async () => {
      const handler = jest.fn();
      consumer.on('ORDER_CREATED', handler);

      producer.produceOrderCreated({
        customerId: 'CUST-001',
        items: [],
        totalAmount: 50
      });

      await consumer.consume();

      expect(handler).toHaveBeenCalledTimes(1);
      expect(handler.mock.calls[0][0].eventType).toBe('ORDER_CREATED');
    });

    test('should call correct handler for different event types', async () => {
      const createdHandler = jest.fn();
      const cancelledHandler = jest.fn();

      consumer.on('ORDER_CREATED', createdHandler);
      consumer.on('ORDER_CANCELLED', cancelledHandler);

      producer.produceOrderCreated({ customerId: 'C1', items: [], totalAmount: 0 });
      producer.produceOrderCancelled('ORD-1', 'C1', 'Changed mind');

      await consumer.consume({ maxMessages: 10 });

      expect(createdHandler).toHaveBeenCalledTimes(1);
      expect(cancelledHandler).toHaveBeenCalledTimes(1);
    });

    test('should skip messages without handlers', async () => {
      // No handler registered
      producer.produceOrderCreated({
        customerId: 'CUST-001',
        items: [],
        totalAmount: 0
      });

      const results = await consumer.consume();

      expect(results[0].result.success).toBe(true);
      expect(results[0].result.skipped).toBe(true);
    });

    test('should handle async handlers', async () => {
      const processed = [];

      consumer.on('ORDER_CREATED', async (event) => {
        await new Promise(resolve => setTimeout(resolve, 10));
        processed.push(event.data.orderId);
      });

      producer.produceOrderCreated({ customerId: 'C1', items: [], totalAmount: 0 });
      producer.produceOrderCreated({ customerId: 'C2', items: [], totalAmount: 0 });

      await consumer.consume({ maxMessages: 10 });

      expect(processed).toHaveLength(2);
    });
  });

  describe('Error Handling', () => {
    test('should capture handler errors', async () => {
      consumer.on('ORDER_CREATED', () => {
        throw new Error('Handler failed');
      });

      producer.produceOrderCreated({
        customerId: 'CUST-001',
        items: [],
        totalAmount: 0
      });

      const results = await consumer.consume();

      expect(results[0].result.success).toBe(false);
      expect(results[0].result.error.message).toBe('Handler failed');
    });

    test('should track error statistics', async () => {
      consumer.on('ORDER_CREATED', () => {
        throw new Error('Failed');
      });

      producer.produceOrderCreated({ customerId: 'C1', items: [], totalAmount: 0 });

      await consumer.consume();

      const stats = consumer.getStats();
      expect(stats.errors).toBe(1);
    });

    test('should continue processing after error', async () => {
      let callCount = 0;
      consumer.on('ORDER_CREATED', () => {
        callCount++;
        if (callCount === 1) throw new Error('First fails');
      });

      producer.produceOrderCreated({ customerId: 'C1', items: [], totalAmount: 0 });
      producer.produceOrderCreated({ customerId: 'C2', items: [], totalAmount: 0 });

      const results = await consumer.consume({ maxMessages: 10 });

      expect(results).toHaveLength(2);
      expect(results[0].result.success).toBe(false);
      expect(results[1].result.success).toBe(true);
    });
  });

  describe('Offset Management', () => {
    test('should track consumer lag', async () => {
      // Produce messages without consuming
      for (let i = 0; i < 5; i++) {
        producer.produceOrderCreated({
          customerId: `CUST-${i}`,
          items: [],
          totalAmount: 0
        });
      }

      const lagBefore = consumer.getLag();
      expect(lagBefore).toBe(5);

      await consumer.consume({ maxMessages: 3 });

      const lagAfter = consumer.getLag();
      expect(lagAfter).toBe(2);
    });

    test('should seek to beginning', async () => {
      producer.produceOrderCreated({ customerId: 'C1', items: [], totalAmount: 0 });

      // Consume message
      await consumer.consume();

      // Seek back to beginning
      consumer.seekToBeginning();

      // Should be able to consume again
      const results = await consumer.consume();
      expect(results).toHaveLength(1);
    });

    test('should seek to end', async () => {
      producer.produceOrderCreated({ customerId: 'C1', items: [], totalAmount: 0 });

      // Seek to end without consuming
      consumer.seekToEnd();

      // Produce new message
      producer.produceOrderCreated({ customerId: 'C2', items: [], totalAmount: 0 });

      // Should only get new message
      const results = await consumer.consume();
      expect(results).toHaveLength(1);

      const event = JSON.parse(results[0].message.value);
      expect(event.data.customerId).toBe('C2');
    });
  });

  describe('Consumer Groups', () => {
    test('should support multiple consumer groups', async () => {
      const consumer1 = new OrderConsumer(broker, 'group-1');
      const consumer2 = new OrderConsumer(broker, 'group-2');

      await consumer1.initialize();
      await consumer2.initialize();

      producer.produceOrderCreated({ customerId: 'C1', items: [], totalAmount: 0 });

      // Both groups should receive the message
      const results1 = await consumer1.consume();
      const results2 = await consumer2.consume();

      expect(results1).toHaveLength(1);
      expect(results2).toHaveLength(1);
    });

    test('should maintain separate offsets per group', async () => {
      const consumer1 = new OrderConsumer(broker, 'group-1');
      const consumer2 = new OrderConsumer(broker, 'group-2');

      await consumer1.initialize();
      await consumer2.initialize();

      producer.produceOrderCreated({ customerId: 'C1', items: [], totalAmount: 0 });
      producer.produceOrderCreated({ customerId: 'C2', items: [], totalAmount: 0 });

      // Group 1 consumes all
      await consumer1.consume({ maxMessages: 10 });

      // Group 2 consumes only first
      await consumer2.consume({ maxMessages: 1 });

      expect(consumer1.getLag()).toBe(0);
      expect(consumer2.getLag()).toBe(1);
    });
  });

  describe('Statistics', () => {
    test('should track processed messages count', async () => {
      consumer.on('ORDER_CREATED', () => {});

      for (let i = 0; i < 3; i++) {
        producer.produceOrderCreated({ customerId: `C${i}`, items: [], totalAmount: 0 });
      }

      await consumer.consume({ maxMessages: 10 });

      const stats = consumer.getStats();
      expect(stats.processed).toBe(3);
      expect(stats.successRate).toBe(1);
    });

    test('should calculate success rate', async () => {
      let count = 0;
      consumer.on('ORDER_CREATED', () => {
        count++;
        if (count === 2) throw new Error('Fail');
      });

      for (let i = 0; i < 4; i++) {
        producer.produceOrderCreated({ customerId: `C${i}`, items: [], totalAmount: 0 });
      }

      await consumer.consume({ maxMessages: 10 });

      const stats = consumer.getStats();
      expect(stats.processed).toBe(3); // 3 successful
      expect(stats.errors).toBe(1);
      expect(stats.successRate).toBe(0.75);
    });
  });

  describe('Message Order', () => {
    test('should maintain order within partition', async () => {
      const customerId = 'CUST-001'; // Same key = same partition
      const orderIds = [];

      consumer.on('ORDER_CREATED', (event) => {
        orderIds.push(event.data.orderId);
      });

      // Produce in order
      for (let i = 0; i < 5; i++) {
        producer.produceOrderCreated({
          orderId: `ORD-${i}`,
          customerId,
          items: [],
          totalAmount: 0
        });
      }

      await consumer.consume({ maxMessages: 10 });

      // Should receive in same order
      expect(orderIds).toEqual(['ORD-0', 'ORD-1', 'ORD-2', 'ORD-3', 'ORD-4']);
    });
  });
});
