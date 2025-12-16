/**
 * Producer Integration Tests
 *
 * Tests for Kafka producer functionality including:
 * - Message production
 * - Partitioning strategies
 * - Headers and metadata
 * - Batch operations
 * - Error handling
 */

const { MockKafkaBroker } = require('../../src/mock-kafka-server');
const { OrderProducer } = require('../../src/producers/order-producer');

describe('Order Producer Integration Tests', () => {
  let broker;
  let producer;

  beforeEach(() => {
    broker = new MockKafkaBroker();
    producer = new OrderProducer(broker);
    producer.initialize();
  });

  afterEach(() => {
    broker.reset();
  });

  describe('Topic Management', () => {
    test('should create order topic with correct partitions', () => {
      const metadata = broker.getTopicMetadata('orders');

      expect(metadata.name).toBe('orders');
      expect(metadata.partitions).toBe(6);
    });

    test('should create DLQ topic', () => {
      const metadata = broker.getTopicMetadata('orders-dlq');

      expect(metadata.name).toBe('orders-dlq');
      expect(metadata.partitions).toBe(1);
    });
  });

  describe('Order Created Events', () => {
    test('should produce ORDER_CREATED event with correct structure', () => {
      const order = {
        customerId: 'CUST-001',
        items: [{ productId: 'PROD-1', quantity: 2, price: 29.99 }],
        totalAmount: 59.98
      };

      const result = producer.produceOrderCreated(order);

      expect(result).toHaveLength(1);
      expect(result[0]).toHaveProperty('partition');
      expect(result[0]).toHaveProperty('offset');
      expect(result[0]).toHaveProperty('messageId');
    });

    test('should include all required fields in event', () => {
      const order = {
        customerId: 'CUST-001',
        items: [{ productId: 'PROD-1', quantity: 1, price: 10 }],
        totalAmount: 10
      };

      producer.produceOrderCreated(order);

      // Consume to verify
      broker.createConsumerGroup('test-group');
      broker.subscribe('test-group', 'orders');
      const messages = broker.consume('test-group', 'orders');

      expect(messages).toHaveLength(1);
      const event = JSON.parse(messages[0].value);

      expect(event.eventType).toBe('ORDER_CREATED');
      expect(event.eventId).toBeDefined();
      expect(event.timestamp).toBeDefined();
      expect(event.data.orderId).toBeDefined();
      expect(event.data.customerId).toBe('CUST-001');
      expect(event.data.status).toBe('CREATED');
    });

    test('should set correct headers', () => {
      const order = {
        customerId: 'CUST-001',
        items: [],
        totalAmount: 0
      };

      producer.produceOrderCreated(order);

      broker.createConsumerGroup('test-group');
      broker.subscribe('test-group', 'orders');
      const messages = broker.consume('test-group', 'orders');

      expect(messages[0].headers['event-type']).toBe('ORDER_CREATED');
      expect(messages[0].headers['source']).toBe('order-service');
      expect(messages[0].headers['correlation-id']).toBeDefined();
    });

    test('should use customerId as partition key', () => {
      const order1 = { customerId: 'CUST-001', items: [], totalAmount: 0 };
      const order2 = { customerId: 'CUST-001', items: [], totalAmount: 0 };

      const result1 = producer.produceOrderCreated(order1);
      const result2 = producer.produceOrderCreated(order2);

      // Same customer should go to same partition
      expect(result1[0].partition).toBe(result2[0].partition);
    });

    test('should distribute different customers across partitions', () => {
      const partitions = new Set();

      // Produce orders for many different customers
      for (let i = 0; i < 100; i++) {
        const result = producer.produceOrderCreated({
          customerId: `CUST-${i}`,
          items: [],
          totalAmount: 0
        });
        partitions.add(result[0].partition);
      }

      // Should use multiple partitions
      expect(partitions.size).toBeGreaterThan(1);
    });
  });

  describe('Order Updated Events', () => {
    test('should produce ORDER_UPDATED event', () => {
      const result = producer.produceOrderUpdated(
        'ORD-001',
        'CUST-001',
        { status: 'PROCESSING', notes: 'Being prepared' }
      );

      expect(result).toHaveLength(1);

      broker.createConsumerGroup('test-group');
      broker.subscribe('test-group', 'orders');
      const messages = broker.consume('test-group', 'orders');
      const event = JSON.parse(messages[0].value);

      expect(event.eventType).toBe('ORDER_UPDATED');
      expect(event.data.orderId).toBe('ORD-001');
      expect(event.data.updates.status).toBe('PROCESSING');
    });
  });

  describe('Order Cancelled Events', () => {
    test('should produce ORDER_CANCELLED event with reason', () => {
      producer.produceOrderCancelled('ORD-001', 'CUST-001', 'Customer requested');

      broker.createConsumerGroup('test-group');
      broker.subscribe('test-group', 'orders');
      const messages = broker.consume('test-group', 'orders');
      const event = JSON.parse(messages[0].value);

      expect(event.eventType).toBe('ORDER_CANCELLED');
      expect(event.data.reason).toBe('Customer requested');
      expect(event.data.status).toBe('CANCELLED');
      expect(event.data.cancelledAt).toBeDefined();
    });
  });

  describe('Order Shipped Events', () => {
    test('should produce ORDER_SHIPPED event with shipping info', () => {
      producer.produceOrderShipped('ORD-001', 'CUST-001', {
        carrier: 'FedEx',
        trackingNumber: 'FX123456789',
        estimatedDelivery: '2024-01-15'
      });

      broker.createConsumerGroup('test-group');
      broker.subscribe('test-group', 'orders');
      const messages = broker.consume('test-group', 'orders');
      const event = JSON.parse(messages[0].value);

      expect(event.eventType).toBe('ORDER_SHIPPED');
      expect(event.data.shipping.carrier).toBe('FedEx');
      expect(event.data.shipping.trackingNumber).toBe('FX123456789');
      expect(event.data.shipping.shippedAt).toBeDefined();
    });
  });

  describe('Batch Production', () => {
    test('should produce multiple orders in batch', () => {
      const orders = [
        { orderId: 'ORD-1', customerId: 'CUST-1', items: [], totalAmount: 100 },
        { orderId: 'ORD-2', customerId: 'CUST-2', items: [], totalAmount: 200 },
        { orderId: 'ORD-3', customerId: 'CUST-3', items: [], totalAmount: 300 }
      ];

      const results = producer.produceBatch(orders);

      expect(results).toHaveLength(3);

      const metadata = broker.getTopicMetadata('orders');
      expect(metadata.messageCount).toBe(3);
    });

    test('should mark batch messages with header', () => {
      const orders = [
        { orderId: 'ORD-1', customerId: 'CUST-1', items: [], totalAmount: 100 }
      ];

      producer.produceBatch(orders);

      broker.createConsumerGroup('test-group');
      broker.subscribe('test-group', 'orders');
      const messages = broker.consume('test-group', 'orders');

      expect(messages[0].headers['batch']).toBe('true');
    });
  });

  describe('Dead Letter Queue', () => {
    test('should send failed messages to DLQ', () => {
      const originalMessage = {
        key: 'CUST-001',
        value: JSON.stringify({ orderId: 'ORD-001' })
      };
      const error = new Error('Processing failed');

      producer.sendToDLQ(originalMessage, error);

      broker.createConsumerGroup('dlq-group');
      broker.subscribe('dlq-group', 'orders-dlq');
      const messages = broker.consume('dlq-group', 'orders-dlq');

      expect(messages).toHaveLength(1);
      const dlqEvent = JSON.parse(messages[0].value);

      expect(dlqEvent.originalMessage).toEqual(originalMessage);
      expect(dlqEvent.error.message).toBe('Processing failed');
      expect(dlqEvent.retryCount).toBe(1);
    });

    test('should increment retry count on DLQ', () => {
      const originalMessage = {
        key: 'CUST-001',
        value: '{}',
        retryCount: 2
      };

      producer.sendToDLQ(originalMessage, new Error('Failed again'));

      broker.createConsumerGroup('dlq-group');
      broker.subscribe('dlq-group', 'orders-dlq');
      const messages = broker.consume('dlq-group', 'orders-dlq');
      const dlqEvent = JSON.parse(messages[0].value);

      expect(dlqEvent.retryCount).toBe(3);
    });
  });

  describe('Error Handling', () => {
    test('should throw error when producing to non-existent topic', () => {
      expect(() => {
        broker.produce('non-existent', { value: 'test' });
      }).toThrow("Topic 'non-existent' does not exist");
    });
  });
});
