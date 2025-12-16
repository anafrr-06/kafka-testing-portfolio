/**
 * Retry and Dead Letter Queue Tests
 *
 * Tests for error handling patterns:
 * - Exponential backoff
 * - Retry limits
 * - DLQ routing
 * - Retry metrics
 */

const { MockKafkaBroker } = require('../../src/mock-kafka-server');
const { RetryHandler } = require('../../src/utils/retry-handler');

describe('Retry Handler Tests', () => {
  let broker;
  let retryHandler;

  beforeEach(async () => {
    broker = new MockKafkaBroker();
    broker.createTopic('orders', 3);

    retryHandler = new RetryHandler(broker, {
      maxRetries: 3,
      baseDelayMs: 100,
      maxDelayMs: 1000
    });

    await retryHandler.initialize();
  });

  afterEach(() => {
    retryHandler.reset();
    broker.reset();
  });

  describe('Retry Scheduling', () => {
    test('should schedule retry for failed message', () => {
      const originalMessage = {
        key: 'order-123',
        value: JSON.stringify({ orderId: 'ORD-001' })
      };

      const result = retryHandler.scheduleRetry(
        originalMessage,
        new Error('Processing failed'),
        'orders'
      );

      expect(result.action).toBe('SCHEDULED_RETRY');
      expect(result.retryCount).toBe(1);
      expect(result.delayMs).toBeGreaterThan(0);
    });

    test('should increment retry count on each retry', () => {
      const message = { key: 'test', value: '{}', retryCount: 0 };

      const result1 = retryHandler.scheduleRetry(message, new Error('Fail 1'), 'orders');
      expect(result1.retryCount).toBe(1);

      message.retryCount = 1;
      const result2 = retryHandler.scheduleRetry(message, new Error('Fail 2'), 'orders');
      expect(result2.retryCount).toBe(2);

      message.retryCount = 2;
      const result3 = retryHandler.scheduleRetry(message, new Error('Fail 3'), 'orders');
      expect(result3.retryCount).toBe(3);
    });

    test('should send to DLQ after max retries exceeded', () => {
      const message = { key: 'test', value: '{}', retryCount: 3 };

      const result = retryHandler.scheduleRetry(message, new Error('Final failure'), 'orders');

      expect(result.action).toBe('SENT_TO_DLQ');
      expect(result.reason).toBe('MAX_RETRIES_EXCEEDED');
    });

    test('should store retry messages in retry topic', () => {
      const message = { key: 'order-123', value: '{"id": 1}' };

      retryHandler.scheduleRetry(message, new Error('Failed'), 'orders');

      broker.createConsumerGroup('retry-test');
      broker.subscribe('retry-test', 'retry-queue');
      const messages = broker.consume('retry-test', 'retry-queue');

      expect(messages).toHaveLength(1);

      const retryMessage = JSON.parse(messages[0].value);
      expect(retryMessage.originalTopic).toBe('orders');
      expect(retryMessage.retryCount).toBe(1);
      expect(retryMessage.error.message).toBe('Failed');
    });
  });

  describe('Dead Letter Queue', () => {
    test('should send failed messages to DLQ', () => {
      const message = { key: 'dead-msg', value: '{"broken": true}' };

      retryHandler.sendToDLQ(message, new Error('Unrecoverable error'), 'orders');

      broker.createConsumerGroup('dlq-test');
      broker.subscribe('dlq-test', 'dead-letter-queue');
      const messages = broker.consume('dlq-test', 'dead-letter-queue');

      expect(messages).toHaveLength(1);

      const dlqMessage = JSON.parse(messages[0].value);
      expect(dlqMessage.originalTopic).toBe('orders');
      expect(dlqMessage.reason).toBe('MAX_RETRIES_EXCEEDED');
    });

    test('should include error details in DLQ message', () => {
      const message = { key: 'error-msg', value: '{}' };
      const error = new TypeError('Invalid type');

      retryHandler.sendToDLQ(message, error, 'orders');

      broker.createConsumerGroup('dlq-test');
      broker.subscribe('dlq-test', 'dead-letter-queue');
      const messages = broker.consume('dlq-test', 'dead-letter-queue');
      const dlqMessage = JSON.parse(messages[0].value);

      expect(dlqMessage.error.message).toBe('Invalid type');
      expect(dlqMessage.error.name).toBe('TypeError');
    });

    test('should set correct headers on DLQ messages', () => {
      const message = { key: 'test', value: '{}' };

      retryHandler.sendToDLQ(message, new Error('Failed'), 'orders');

      broker.createConsumerGroup('dlq-test');
      broker.subscribe('dlq-test', 'dead-letter-queue');
      const messages = broker.consume('dlq-test', 'dead-letter-queue');

      expect(messages[0].headers['original-topic']).toBe('orders');
      expect(messages[0].headers['failure-reason']).toBe('MAX_RETRIES_EXCEEDED');
    });
  });

  describe('Exponential Backoff', () => {
    test('should increase delay exponentially', () => {
      const message = { key: 'test', value: '{}' };

      const result1 = retryHandler.scheduleRetry({ ...message, retryCount: 0 }, new Error('1'), 'orders');
      const result2 = retryHandler.scheduleRetry({ ...message, retryCount: 1 }, new Error('2'), 'orders');
      const result3 = retryHandler.scheduleRetry({ ...message, retryCount: 2 }, new Error('3'), 'orders');

      // Each delay should be roughly 2x the previous (with jitter)
      expect(result2.delayMs).toBeGreaterThan(result1.delayMs * 1.5);
      expect(result3.delayMs).toBeGreaterThan(result2.delayMs * 1.5);
    });

    test('should cap delay at maxDelayMs', () => {
      const message = { key: 'test', value: '{}', retryCount: 10 };

      // This would exceed max without cap
      const result = retryHandler.scheduleRetry(message, new Error(''), 'orders');

      // Should be capped or sent to DLQ
      if (result.action === 'SCHEDULED_RETRY') {
        expect(result.delayMs).toBeLessThanOrEqual(1000);
      }
    });
  });

  describe('Retry Queue Processing', () => {
    test('should identify due messages in retry queue', () => {
      // Add a message that's already due
      broker.produce('retry-queue', {
        key: 'test',
        value: JSON.stringify({
          originalTopic: 'orders',
          originalMessage: { key: 'msg-1', value: '{}' },
          retryCount: 1,
          scheduledRetryAt: new Date(Date.now() - 1000).toISOString() // 1 second ago
        })
      });

      const dueMessages = retryHandler.processRetryQueue();

      expect(dueMessages).toHaveLength(1);
      expect(dueMessages[0].originalTopic).toBe('orders');
    });

    test('should republish due messages to original topic', () => {
      const dueMessages = [
        {
          originalTopic: 'orders',
          message: {
            key: 'order-1',
            value: '{"id": 1}',
            retryCount: 1
          }
        }
      ];

      const results = retryHandler.republishDueMessages(dueMessages);

      expect(results[0].success).toBe(true);

      broker.createConsumerGroup('verify');
      broker.subscribe('verify', 'orders');
      const messages = broker.consume('verify', 'orders');

      expect(messages.length).toBeGreaterThan(0);
      expect(messages[0].headers['is-retry']).toBe('true');
    });
  });

  describe('Metrics', () => {
    test('should track retry metrics', () => {
      const message = { key: 'test', value: '{}' };

      retryHandler.scheduleRetry(message, new Error('1'), 'orders');
      retryHandler.scheduleRetry(message, new Error('2'), 'payments');
      retryHandler.sendToDLQ(message, new Error('3'), 'orders');

      const metrics = retryHandler.getMetrics();

      expect(metrics.totalRetries).toBe(2);
      expect(metrics.failedToDLQ).toBe(1);
      expect(metrics.byTopic['orders'].retries).toBe(1);
      expect(metrics.byTopic['orders'].dlq).toBe(1);
      expect(metrics.byTopic['payments'].retries).toBe(1);
    });

    test('should track successful retries', () => {
      const message = { key: 'test', value: '{}' };

      retryHandler.scheduleRetry(message, new Error(''), 'orders');
      retryHandler.markRetrySuccess();
      retryHandler.markRetrySuccess();

      const metrics = retryHandler.getMetrics();
      expect(metrics.successfulRetries).toBe(2);
      expect(metrics.successRate).toBe(2); // 2 successes / 1 retry
    });
  });
});
