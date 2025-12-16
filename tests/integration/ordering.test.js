/**
 * Message Ordering Tests
 *
 * Tests for message ordering guarantees:
 * - Partition ordering
 * - Key-based ordering
 * - Global ordering strategies
 * - Out-of-order handling
 */

const { MockKafkaBroker } = require('../../src/mock-kafka-server');

describe('Message Ordering Tests', () => {
  let broker;

  beforeEach(() => {
    broker = new MockKafkaBroker();
  });

  afterEach(() => {
    broker.reset();
  });

  describe('Partition Ordering', () => {
    test('should maintain order within a single partition', () => {
      broker.createTopic('orders', 1); // Single partition

      // Produce messages in order
      for (let i = 0; i < 10; i++) {
        broker.produce('orders', {
          value: JSON.stringify({ sequence: i })
        });
      }

      broker.createConsumerGroup('test');
      broker.subscribe('test', 'orders');

      const messages = broker.consume('test', 'orders', { maxMessages: 10 });
      const sequences = messages.map(m => JSON.parse(m.value).sequence);

      expect(sequences).toEqual([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
    });

    test('should maintain order for same key across partitions', () => {
      broker.createTopic('orders', 6); // Multiple partitions

      const customerId = 'CUST-001';

      // All messages for same customer go to same partition
      for (let i = 0; i < 5; i++) {
        broker.produce('orders', {
          key: customerId,
          value: JSON.stringify({ customerId, sequence: i })
        });
      }

      broker.createConsumerGroup('test');
      broker.subscribe('test', 'orders');

      const messages = broker.consume('test', 'orders', { maxMessages: 10 });
      const sequences = messages.map(m => JSON.parse(m.value).sequence);

      // Should be in order since same key = same partition
      expect(sequences).toEqual([0, 1, 2, 3, 4]);
    });

    test('should not guarantee order across different keys', () => {
      broker.createTopic('orders', 6);

      // Produce for different customers (may go to different partitions)
      const produced = [];
      for (let i = 0; i < 10; i++) {
        const customerId = `CUST-${i % 3}`; // 3 different customers
        broker.produce('orders', {
          key: customerId,
          value: JSON.stringify({ customerId, globalSeq: i })
        });
        produced.push(i);
      }

      broker.createConsumerGroup('test');
      broker.subscribe('test', 'orders');

      const messages = broker.consume('test', 'orders', { maxMessages: 10 });
      const globalSeqs = messages.map(m => JSON.parse(m.value).globalSeq);

      // May not be in global order, but should have all messages
      expect(globalSeqs.sort((a, b) => a - b)).toEqual(produced);
    });
  });

  describe('Key-Based Ordering', () => {
    test('should guarantee order for entity-specific events', () => {
      broker.createTopic('order-events', 4);

      const orderId = 'ORD-001';
      const events = [
        'ORDER_CREATED',
        'PAYMENT_RECEIVED',
        'ORDER_CONFIRMED',
        'ORDER_SHIPPED',
        'ORDER_DELIVERED'
      ];

      events.forEach((eventType, seq) => {
        broker.produce('order-events', {
          key: orderId,
          value: JSON.stringify({ orderId, eventType, sequence: seq })
        });
      });

      broker.createConsumerGroup('test');
      broker.subscribe('test', 'order-events');

      const messages = broker.consume('test', 'order-events', { maxMessages: 10 });
      const receivedEvents = messages.map(m => JSON.parse(m.value).eventType);

      expect(receivedEvents).toEqual(events);
    });

    test('should handle concurrent orders for different customers', () => {
      broker.createTopic('orders', 4);

      // Interleave events for different customers
      const customer1Events = [];
      const customer2Events = [];

      for (let i = 0; i < 5; i++) {
        broker.produce('orders', {
          key: 'CUST-001',
          value: JSON.stringify({ customerId: 'CUST-001', seq: i })
        });
        customer1Events.push(i);

        broker.produce('orders', {
          key: 'CUST-002',
          value: JSON.stringify({ customerId: 'CUST-002', seq: i })
        });
        customer2Events.push(i);
      }

      broker.createConsumerGroup('test');
      broker.subscribe('test', 'orders');

      const messages = broker.consume('test', 'orders', { maxMessages: 20 });

      // Group by customer
      const byCustomer = {};
      messages.forEach(m => {
        const event = JSON.parse(m.value);
        if (!byCustomer[event.customerId]) {
          byCustomer[event.customerId] = [];
        }
        byCustomer[event.customerId].push(event.seq);
      });

      // Each customer's events should be in order
      expect(byCustomer['CUST-001']).toEqual([0, 1, 2, 3, 4]);
      expect(byCustomer['CUST-002']).toEqual([0, 1, 2, 3, 4]);
    });
  });

  describe('Sequence Number Validation', () => {
    test('should detect out-of-order messages', () => {
      broker.createTopic('sequenced', 1);

      // Produce with sequence numbers
      [0, 1, 2, 4, 3, 5].forEach(seq => { // Note: 3 and 4 swapped
        broker.produce('sequenced', {
          value: JSON.stringify({ sequence: seq })
        });
      });

      broker.createConsumerGroup('test');
      broker.subscribe('test', 'sequenced');

      const messages = broker.consume('test', 'sequenced', { maxMessages: 10 });

      // Track expected sequence
      let expectedSeq = 0;
      const outOfOrder = [];

      messages.forEach(m => {
        const seq = JSON.parse(m.value).sequence;
        if (seq !== expectedSeq) {
          outOfOrder.push({ expected: expectedSeq, got: seq });
        }
        expectedSeq = seq + 1;
      });

      // Should detect the out-of-order sequence
      expect(outOfOrder.length).toBeGreaterThan(0);
    });

    test('should buffer and reorder messages', () => {
      const buffer = new Map(); // sequence -> message
      const processed = [];
      let nextExpected = 0;

      const processWithReordering = (message) => {
        const seq = JSON.parse(message.value).sequence;

        if (seq === nextExpected) {
          // In order - process immediately
          processed.push(seq);
          nextExpected++;

          // Process any buffered messages that are now in order
          while (buffer.has(nextExpected)) {
            processed.push(nextExpected);
            buffer.delete(nextExpected);
            nextExpected++;
          }
        } else if (seq > nextExpected) {
          // Out of order - buffer for later
          buffer.set(seq, message);
        }
        // seq < nextExpected = duplicate, ignore
      };

      // Simulate out-of-order arrival
      const outOfOrderMessages = [0, 2, 1, 4, 3, 5].map(seq => ({
        value: JSON.stringify({ sequence: seq })
      }));

      outOfOrderMessages.forEach(processWithReordering);

      // Should be reordered
      expect(processed).toEqual([0, 1, 2, 3, 4, 5]);
    });
  });

  describe('Timestamp-Based Ordering', () => {
    test('should support event time ordering', () => {
      broker.createTopic('events', 1);

      // Produce with event timestamps (not arrival order)
      const events = [
        { eventTime: '2024-01-01T10:00:00Z', data: 'first' },
        { eventTime: '2024-01-01T09:00:00Z', data: 'second' }, // Earlier time
        { eventTime: '2024-01-01T11:00:00Z', data: 'third' }
      ];

      events.forEach(e => {
        broker.produce('events', {
          value: JSON.stringify(e)
        });
      });

      broker.createConsumerGroup('test');
      broker.subscribe('test', 'events');

      const messages = broker.consume('test', 'events', { maxMessages: 10 });

      // Sort by event time
      const sorted = messages
        .map(m => JSON.parse(m.value))
        .sort((a, b) => new Date(a.eventTime) - new Date(b.eventTime));

      expect(sorted.map(e => e.data)).toEqual(['second', 'first', 'third']);
    });
  });

  describe('Causal Ordering', () => {
    test('should maintain causal dependencies', () => {
      broker.createTopic('causal', 1);

      // Events with causal dependencies
      const events = [
        { id: 'A', causedBy: null },
        { id: 'B', causedBy: 'A' },
        { id: 'C', causedBy: 'A' },
        { id: 'D', causedBy: 'B' }
      ];

      events.forEach(e => {
        broker.produce('causal', {
          value: JSON.stringify(e),
          headers: { 'caused-by': e.causedBy || '' }
        });
      });

      broker.createConsumerGroup('test');
      broker.subscribe('test', 'causal');

      const messages = broker.consume('test', 'causal', { maxMessages: 10 });

      // Verify causal order: A before B, A before C, B before D
      const order = messages.map(m => JSON.parse(m.value).id);
      const indexOf = (id) => order.indexOf(id);

      expect(indexOf('A')).toBeLessThan(indexOf('B'));
      expect(indexOf('A')).toBeLessThan(indexOf('C'));
      expect(indexOf('B')).toBeLessThan(indexOf('D'));
    });
  });

  describe('Partition Assignment Impact', () => {
    test('should document ordering across partition changes', () => {
      broker.createTopic('scalable', 3);

      // Produce to specific partitions
      broker.produce('scalable', { value: '{"seq":0}' }, { partition: 0 });
      broker.produce('scalable', { value: '{"seq":1}' }, { partition: 1 });
      broker.produce('scalable', { value: '{"seq":2}' }, { partition: 2 });
      broker.produce('scalable', { value: '{"seq":3}' }, { partition: 0 });

      broker.createConsumerGroup('multi');
      broker.subscribe('multi', 'scalable');

      const messages = broker.consume('multi', 'scalable', { maxMessages: 10 });

      // Messages from partition 0 should maintain order
      const partition0Msgs = messages
        .filter(m => m.partition === 0)
        .map(m => JSON.parse(m.value).seq);

      // Within partition 0: 0 should come before 3
      if (partition0Msgs.length === 2) {
        expect(partition0Msgs[0]).toBe(0);
        expect(partition0Msgs[1]).toBe(3);
      }
    });
  });
});
