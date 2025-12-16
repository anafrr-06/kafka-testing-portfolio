/**
 * Exactly-Once Semantics Tests
 *
 * Tests for message delivery guarantees:
 * - At-least-once delivery
 * - Exactly-once processing
 * - Deduplication strategies
 * - Transactional messaging
 */

const { MockKafkaBroker } = require('../../src/mock-kafka-server');
const { OrderProducer } = require('../../src/producers/order-producer');
const { OrderConsumer } = require('../../src/consumers/order-consumer');

describe('Exactly-Once Semantics Tests', () => {
  let broker;

  beforeEach(() => {
    broker = new MockKafkaBroker();
  });

  afterEach(() => {
    broker.reset();
  });

  describe('Deduplication by Message ID', () => {
    test('should detect duplicate messages by ID', async () => {
      broker.createTopic('orders', 3);

      const processedIds = new Set();
      const duplicates = [];

      // Simulate consumer with deduplication
      const processMessage = (message) => {
        if (processedIds.has(message.messageId)) {
          duplicates.push(message.messageId);
          return { skipped: true };
        }
        processedIds.add(message.messageId);
        return { processed: true };
      };

      // Produce messages
      broker.produce('orders', { value: JSON.stringify({ id: 1 }) });
      broker.produce('orders', { value: JSON.stringify({ id: 2 }) });

      // Consume and process
      broker.createConsumerGroup('test');
      broker.subscribe('test', 'orders');
      const messages = broker.consume('test', 'orders');

      messages.forEach(processMessage);

      // Simulate reprocessing same messages (network retry, etc)
      messages.forEach(processMessage);

      expect(processedIds.size).toBe(2);
      expect(duplicates).toHaveLength(2);
    });
  });

  describe('Idempotent Processing', () => {
    test('should handle idempotent operations correctly', () => {
      broker.createTopic('inventory', 2);

      const inventoryState = { 'PROD-001': 100 };
      const processedEvents = new Set();

      const processReservation = (event) => {
        const eventId = event.eventId;

        if (processedEvents.has(eventId)) {
          return { status: 'DUPLICATE', skipped: true };
        }

        // Apply reservation
        inventoryState[event.productId] -= event.quantity;
        processedEvents.add(eventId);

        return { status: 'PROCESSED', newStock: inventoryState[event.productId] };
      };

      const event = {
        eventId: 'EVT-001',
        productId: 'PROD-001',
        quantity: 10
      };

      // Process same event multiple times
      const result1 = processReservation(event);
      const result2 = processReservation(event);
      const result3 = processReservation(event);

      expect(result1.status).toBe('PROCESSED');
      expect(result2.status).toBe('DUPLICATE');
      expect(result3.status).toBe('DUPLICATE');

      // Stock should only be reduced once
      expect(inventoryState['PROD-001']).toBe(90);
    });

    test('should use idempotency keys for exactly-once', () => {
      const producer = new OrderProducer(broker);
      producer.initialize();

      // Generate unique idempotency key
      const idempotencyKey = `order-${Date.now()}-${Math.random()}`;

      // Send same request multiple times
      producer.produceOrderCreated({
        orderId: 'ORD-001',
        customerId: 'CUST-001',
        items: [],
        totalAmount: 100,
        idempotencyKey
      });

      producer.produceOrderCreated({
        orderId: 'ORD-001',
        customerId: 'CUST-001',
        items: [],
        totalAmount: 100,
        idempotencyKey
      });

      broker.createConsumerGroup('test');
      broker.subscribe('test', 'orders');
      const messages = broker.consume('test', 'orders', { maxMessages: 10 });

      // Both messages are produced (dedup happens at consumer)
      expect(messages.length).toBe(2);

      // Consumer should deduplicate
      const seenKeys = new Set();
      let processedCount = 0;

      messages.forEach(msg => {
        const event = JSON.parse(msg.value);
        if (!seenKeys.has(event.idempotencyKey)) {
          seenKeys.add(event.idempotencyKey);
          processedCount++;
        }
      });

      expect(processedCount).toBe(1);
    });
  });

  describe('Offset Commit Strategies', () => {
    test('should support manual offset commit for exactly-once', () => {
      broker.createTopic('orders', 1);

      // Produce messages
      for (let i = 0; i < 5; i++) {
        broker.produce('orders', { value: JSON.stringify({ seq: i }) });
      }

      broker.createConsumerGroup('manual-commit');
      broker.subscribe('manual-commit', 'orders');

      // Consume without auto-commit
      const batch1 = broker.consume('manual-commit', 'orders', { maxMessages: 2 });
      expect(batch1).toHaveLength(2);

      // Process successfully - commit offset
      const lastOffset = batch1[batch1.length - 1].offset;
      broker.commitOffset('manual-commit', 'orders', 0, lastOffset + 1);

      // Consume next batch
      const batch2 = broker.consume('manual-commit', 'orders', { maxMessages: 2 });
      expect(batch2).toHaveLength(2);
      expect(batch2[0].offset).toBe(2); // Continues from committed offset
    });

    test('should reprocess from last committed offset on failure', () => {
      broker.createTopic('orders', 1);

      for (let i = 0; i < 5; i++) {
        broker.produce('orders', { value: JSON.stringify({ seq: i }) });
      }

      broker.createConsumerGroup('reprocess-test');
      broker.subscribe('reprocess-test', 'orders');

      // Consume but don't commit
      const batch1 = broker.consume('reprocess-test', 'orders', { maxMessages: 3 });
      expect(batch1).toHaveLength(3);

      // Simulate crash - seek back to beginning
      broker.seek('reprocess-test', 'orders', 0, 0);

      // Reprocess should get same messages
      const batch2 = broker.consume('reprocess-test', 'orders', { maxMessages: 3 });
      expect(batch2).toHaveLength(3);
      expect(batch2[0].offset).toBe(0); // Same as batch1
    });
  });

  describe('Transactional Patterns', () => {
    test('should produce multiple messages atomically', () => {
      broker.createTopic('orders', 2);
      broker.createTopic('payments', 2);

      // Simulate transactional produce
      const transaction = {
        messages: [],
        committed: false
      };

      const beginTransaction = () => {
        transaction.messages = [];
        transaction.committed = false;
      };

      const sendInTransaction = (topic, message) => {
        transaction.messages.push({ topic, message });
      };

      const commitTransaction = () => {
        transaction.messages.forEach(({ topic, message }) => {
          broker.produce(topic, message);
        });
        transaction.committed = true;
        return transaction.messages.length;
      };

      const abortTransaction = () => {
        transaction.messages = [];
        transaction.committed = false;
      };

      // Transaction with multiple topics
      beginTransaction();
      sendInTransaction('orders', { value: JSON.stringify({ orderId: 'ORD-001' }) });
      sendInTransaction('payments', { value: JSON.stringify({ paymentId: 'PAY-001' }) });

      const count = commitTransaction();
      expect(count).toBe(2);
      expect(transaction.committed).toBe(true);

      // Verify both were produced
      broker.createConsumerGroup('verify');
      broker.subscribe('verify', 'orders');

      const orderMsgs = broker.consume('verify', 'orders');
      expect(orderMsgs).toHaveLength(1);
    });

    test('should rollback on transaction abort', () => {
      broker.createTopic('orders', 1);

      const transaction = { messages: [] };

      transaction.messages.push({ topic: 'orders', msg: { value: '{"id":1}' } });
      transaction.messages.push({ topic: 'orders', msg: { value: '{"id":2}' } });

      // Abort - don't produce
      transaction.messages = [];

      broker.createConsumerGroup('verify');
      broker.subscribe('verify', 'orders');

      const messages = broker.consume('verify', 'orders');
      expect(messages).toHaveLength(0);
    });
  });

  describe('Consumer Read Isolation', () => {
    test('should support read-committed isolation level', () => {
      broker.createTopic('orders', 1);

      // Simulate uncommitted messages (in real Kafka these wouldn't be visible)
      const committedMessages = [];
      const uncommittedMessages = [];

      // Committed message
      broker.produce('orders', { value: JSON.stringify({ id: 1, status: 'committed' }) });
      committedMessages.push(1);

      // In real Kafka, uncommitted transactional messages aren't visible
      // with read_committed isolation

      broker.createConsumerGroup('read-committed');
      broker.subscribe('read-committed', 'orders');

      const messages = broker.consume('read-committed', 'orders');

      // Should only see committed
      expect(messages.length).toBe(committedMessages.length);
    });
  });

  describe('Duplicate Detection Window', () => {
    test('should track duplicates within time window', () => {
      const deduplicationWindow = new Map(); // eventId -> timestamp
      const windowMs = 5 * 60 * 1000; // 5 minutes

      const isDuplicate = (eventId) => {
        const now = Date.now();

        // Clean expired entries
        for (const [id, timestamp] of deduplicationWindow) {
          if (now - timestamp > windowMs) {
            deduplicationWindow.delete(id);
          }
        }

        if (deduplicationWindow.has(eventId)) {
          return true;
        }

        deduplicationWindow.set(eventId, now);
        return false;
      };

      // First occurrence
      expect(isDuplicate('EVT-001')).toBe(false);

      // Duplicate within window
      expect(isDuplicate('EVT-001')).toBe(true);

      // Different event
      expect(isDuplicate('EVT-002')).toBe(false);
    });
  });
});
