/**
 * Retry Handler
 *
 * Handles message retry logic with:
 * - Exponential backoff
 * - Max retry limits
 * - Dead letter queue routing
 * - Retry metrics
 */

class RetryHandler {
  constructor(broker, options = {}) {
    this.broker = broker;
    this.maxRetries = options.maxRetries || 3;
    this.baseDelayMs = options.baseDelayMs || 1000;
    this.maxDelayMs = options.maxDelayMs || 30000;
    this.retryTopic = options.retryTopic || 'retry-queue';
    this.dlqTopic = options.dlqTopic || 'dead-letter-queue';
    this.retryMetrics = {
      totalRetries: 0,
      successfulRetries: 0,
      failedToDLQ: 0,
      byTopic: {}
    };
  }

  async initialize() {
    try {
      this.broker.createTopic(this.retryTopic, 1);
    } catch (e) { /* exists */ }

    try {
      this.broker.createTopic(this.dlqTopic, 1);
    } catch (e) { /* exists */ }
  }

  /**
   * Schedule message for retry
   */
  scheduleRetry(originalMessage, error, originalTopic) {
    const retryCount = (originalMessage.retryCount || 0) + 1;

    if (retryCount > this.maxRetries) {
      return this.sendToDLQ(originalMessage, error, originalTopic);
    }

    const delay = this._calculateDelay(retryCount);
    const retryAt = new Date(Date.now() + delay);

    const retryMessage = {
      originalTopic,
      originalMessage,
      retryCount,
      error: {
        message: error.message,
        stack: error.stack
      },
      scheduledRetryAt: retryAt.toISOString(),
      createdAt: new Date().toISOString()
    };

    this.broker.produce(this.retryTopic, {
      key: originalMessage.key,
      value: JSON.stringify(retryMessage),
      headers: {
        'original-topic': originalTopic,
        'retry-count': String(retryCount),
        'retry-at': retryAt.toISOString()
      }
    });

    this._updateMetrics(originalTopic, 'retry');
    this.retryMetrics.totalRetries++;

    return {
      action: 'SCHEDULED_RETRY',
      retryCount,
      scheduledAt: retryAt.toISOString(),
      delayMs: delay
    };
  }

  /**
   * Send message to Dead Letter Queue
   */
  sendToDLQ(originalMessage, error, originalTopic) {
    const dlqMessage = {
      originalTopic,
      originalMessage,
      retryCount: originalMessage.retryCount || 0,
      error: {
        message: error.message,
        stack: error.stack,
        name: error.name
      },
      failedAt: new Date().toISOString(),
      reason: 'MAX_RETRIES_EXCEEDED'
    };

    this.broker.produce(this.dlqTopic, {
      key: originalMessage.key,
      value: JSON.stringify(dlqMessage),
      headers: {
        'original-topic': originalTopic,
        'failure-reason': 'MAX_RETRIES_EXCEEDED'
      }
    });

    this._updateMetrics(originalTopic, 'dlq');
    this.retryMetrics.failedToDLQ++;

    return {
      action: 'SENT_TO_DLQ',
      retryCount: dlqMessage.retryCount,
      reason: 'MAX_RETRIES_EXCEEDED'
    };
  }

  /**
   * Process retry queue (check for due messages)
   */
  processRetryQueue() {
    this.broker.createConsumerGroup('retry-processor');
    this.broker.subscribe('retry-processor', this.retryTopic);

    const messages = this.broker.consume('retry-processor', this.retryTopic, {
      maxMessages: 100
    });

    const dueMessages = [];
    const now = new Date();

    for (const message of messages) {
      const retryMessage = JSON.parse(message.value);
      const scheduledAt = new Date(retryMessage.scheduledRetryAt);

      if (scheduledAt <= now) {
        dueMessages.push({
          originalTopic: retryMessage.originalTopic,
          message: {
            ...retryMessage.originalMessage,
            retryCount: retryMessage.retryCount
          }
        });
      }
    }

    return dueMessages;
  }

  /**
   * Republish due retry messages
   */
  republishDueMessages(dueMessages) {
    const results = [];

    for (const due of dueMessages) {
      try {
        this.broker.produce(due.originalTopic, {
          key: due.message.key,
          value: due.message.value,
          headers: {
            ...due.message.headers,
            'retry-count': String(due.message.retryCount),
            'is-retry': 'true'
          }
        });

        results.push({ success: true, topic: due.originalTopic });
      } catch (error) {
        results.push({ success: false, error: error.message });
      }
    }

    return results;
  }

  /**
   * Calculate exponential backoff delay
   */
  _calculateDelay(retryCount) {
    const delay = this.baseDelayMs * Math.pow(2, retryCount - 1);
    // Add jitter (±20%)
    const jitter = delay * 0.2 * (Math.random() - 0.5);
    return Math.min(delay + jitter, this.maxDelayMs);
  }

  _updateMetrics(topic, type) {
    if (!this.retryMetrics.byTopic[topic]) {
      this.retryMetrics.byTopic[topic] = { retries: 0, dlq: 0 };
    }

    if (type === 'retry') {
      this.retryMetrics.byTopic[topic].retries++;
    } else if (type === 'dlq') {
      this.retryMetrics.byTopic[topic].dlq++;
    }
  }

  /**
   * Mark retry as successful (for tracking)
   */
  markRetrySuccess() {
    this.retryMetrics.successfulRetries++;
  }

  getMetrics() {
    return {
      ...this.retryMetrics,
      successRate: this.retryMetrics.totalRetries > 0
        ? this.retryMetrics.successfulRetries / this.retryMetrics.totalRetries
        : 0
    };
  }

  reset() {
    this.retryMetrics = {
      totalRetries: 0,
      successfulRetries: 0,
      failedToDLQ: 0,
      byTopic: {}
    };
  }
}

module.exports = { RetryHandler };
