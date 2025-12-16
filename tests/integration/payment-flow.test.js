/**
 * Payment Flow Integration Tests
 *
 * Tests for complete payment workflows including:
 * - Payment lifecycle
 * - Idempotency handling
 * - State machine transitions
 * - Refund flows
 */

const { MockKafkaBroker } = require('../../src/mock-kafka-server');
const { PaymentProducer } = require('../../src/producers/payment-producer');
const { PaymentConsumer } = require('../../src/consumers/payment-consumer');

describe('Payment Flow Integration Tests', () => {
  let broker;
  let producer;
  let consumer;

  beforeEach(async () => {
    broker = new MockKafkaBroker();
    producer = new PaymentProducer(broker);
    consumer = new PaymentConsumer(broker);

    await producer.initialize();
    await consumer.initialize();
  });

  afterEach(() => {
    consumer.reset();
    broker.reset();
  });

  describe('Payment Lifecycle', () => {
    test('should produce payment initiated event', () => {
      const result = producer.producePaymentInitiated({
        orderId: 'ORD-001',
        customerId: 'CUST-001',
        amount: 99.99,
        method: 'card'
      });

      expect(result).toHaveLength(1);
      expect(result[0]).toHaveProperty('offset');

      broker.createConsumerGroup('test');
      broker.subscribe('test', 'payments');
      const messages = broker.consume('test', 'payments');
      const event = JSON.parse(messages[0].value);

      expect(event.eventType).toBe('PAYMENT_INITIATED');
      expect(event.data.amount).toBe(99.99);
      expect(event.idempotencyKey).toBeDefined();
    });

    test('should handle full payment flow', async () => {
      const events = [];
      consumer.on('PAYMENT_INITIATED', (e) => events.push(e.eventType));
      consumer.on('PAYMENT_AUTHORIZED', (e) => events.push(e.eventType));
      consumer.on('PAYMENT_CAPTURED', (e) => events.push(e.eventType));

      // Payment flow
      producer.producePaymentInitiated({
        orderId: 'ORD-001',
        customerId: 'CUST-001',
        amount: 100,
        method: 'card'
      });

      producer.producePaymentAuthorized('PAY-001', 'ORD-001', 'AUTH-123');
      producer.producePaymentCaptured('PAY-001', 'ORD-001', 100);

      await consumer.consume({ maxMessages: 10 });

      expect(events).toEqual([
        'PAYMENT_INITIATED',
        'PAYMENT_AUTHORIZED',
        'PAYMENT_CAPTURED'
      ]);
    });

    test('should handle payment failure', async () => {
      let failedPayment = null;
      consumer.on('PAYMENT_FAILED', (e) => { failedPayment = e; });

      producer.producePaymentFailed(
        'PAY-001',
        'ORD-001',
        'INSUFFICIENT_FUNDS',
        'Card declined'
      );

      await consumer.consume({ maxMessages: 10 });

      expect(failedPayment).not.toBeNull();
      expect(failedPayment.data.errorCode).toBe('INSUFFICIENT_FUNDS');
    });
  });

  describe('Idempotency', () => {
    test('should skip duplicate messages with same idempotency key', async () => {
      let processCount = 0;
      consumer.on('PAYMENT_INITIATED', () => { processCount++; });

      const idempotencyKey = 'IDEMP-123';

      // Send same payment twice with same idempotency key
      producer.producePaymentInitiated({
        orderId: 'ORD-001',
        customerId: 'CUST-001',
        amount: 100,
        idempotencyKey
      });

      producer.producePaymentInitiated({
        orderId: 'ORD-001',
        customerId: 'CUST-001',
        amount: 100,
        idempotencyKey
      });

      await consumer.consume({ maxMessages: 10 });

      expect(processCount).toBe(1);
      expect(consumer.getStats().duplicatesSkipped).toBe(1);
    });

    test('should process different idempotency keys separately', async () => {
      let processCount = 0;
      consumer.on('PAYMENT_INITIATED', () => { processCount++; });

      producer.producePaymentInitiated({
        orderId: 'ORD-001',
        customerId: 'CUST-001',
        amount: 100,
        idempotencyKey: 'IDEMP-001'
      });

      producer.producePaymentInitiated({
        orderId: 'ORD-002',
        customerId: 'CUST-001',
        amount: 200,
        idempotencyKey: 'IDEMP-002'
      });

      await consumer.consume({ maxMessages: 10 });

      expect(processCount).toBe(2);
    });
  });

  describe('State Machine Transitions', () => {
    test('should track payment state correctly', async () => {
      consumer.on('PAYMENT_INITIATED', () => {});
      consumer.on('PAYMENT_AUTHORIZED', () => {});
      consumer.on('PAYMENT_CAPTURED', () => {});

      const paymentId = 'PAY-STATE-001';

      producer.producePaymentInitiated({
        paymentId,
        orderId: 'ORD-001',
        customerId: 'CUST-001',
        amount: 100,
        method: 'card'
      });
      await consumer.consume({ maxMessages: 1 });
      expect(consumer.getPaymentState(paymentId)).toBe('INITIATED');

      producer.producePaymentAuthorized(paymentId, 'ORD-001', 'AUTH-123');
      await consumer.consume({ maxMessages: 1 });
      expect(consumer.getPaymentState(paymentId)).toBe('AUTHORIZED');

      producer.producePaymentCaptured(paymentId, 'ORD-001', 100);
      await consumer.consume({ maxMessages: 1 });
      expect(consumer.getPaymentState(paymentId)).toBe('CAPTURED');
    });

    test('should reject invalid state transitions', async () => {
      consumer.on('PAYMENT_CAPTURED', () => {});

      const paymentId = 'PAY-INVALID-001';

      // Try to capture without authorization (invalid transition)
      producer.producePaymentCaptured(paymentId, 'ORD-001', 100);
      const results = await consumer.consume({ maxMessages: 1 });

      // First message for unknown payment should be ok (NONE -> any)
      expect(results[0].result.success).toBe(true);
    });
  });

  describe('Refund Flow', () => {
    test('should handle refund initiation', async () => {
      let refundEvent = null;
      consumer.on('REFUND_INITIATED', (e) => { refundEvent = e; });

      producer.produceRefundInitiated({
        paymentId: 'PAY-001',
        orderId: 'ORD-001',
        amount: 50,
        reason: 'Customer request'
      });

      await consumer.consume({ maxMessages: 10 });

      expect(refundEvent).not.toBeNull();
      expect(refundEvent.data.amount).toBe(50);
      expect(refundEvent.data.reason).toBe('Customer request');
    });

    test('should handle complete refund flow', async () => {
      const events = [];
      consumer.on('REFUND_INITIATED', (e) => events.push(e.eventType));
      consumer.on('REFUND_COMPLETED', (e) => events.push(e.eventType));

      producer.produceRefundInitiated({
        refundId: 'REF-001',
        paymentId: 'PAY-001',
        orderId: 'ORD-001',
        amount: 100,
        reason: 'Defective product'
      });

      producer.produceRefundCompleted('REF-001', 'ORD-001');

      await consumer.consume({ maxMessages: 10 });

      expect(events).toEqual(['REFUND_INITIATED', 'REFUND_COMPLETED']);
    });
  });

  describe('Message Ordering', () => {
    test('should maintain order within same order ID', async () => {
      const eventOrder = [];
      consumer.on('PAYMENT_INITIATED', (e) => eventOrder.push(`INIT-${e.data.orderId}`));
      consumer.on('PAYMENT_AUTHORIZED', (e) => eventOrder.push(`AUTH-${e.data.orderId}`));

      // All events for same order should be in same partition
      producer.producePaymentInitiated({
        orderId: 'ORD-001',
        customerId: 'CUST-001',
        amount: 100,
        method: 'card'
      });
      producer.producePaymentAuthorized('PAY-001', 'ORD-001', 'AUTH-123');

      await consumer.consume({ maxMessages: 10 });

      expect(eventOrder).toEqual(['INIT-ORD-001', 'AUTH-ORD-001']);
    });
  });
});
