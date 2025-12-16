/**
 * Payment Event Consumer
 *
 * Consumes payment events demonstrating:
 * - Saga pattern coordination
 * - Idempotent processing
 * - State machine transitions
 * - Compensation handling
 */

class PaymentConsumer {
  constructor(broker, groupId = 'payment-processor-group') {
    this.broker = broker;
    this.groupId = groupId;
    this.topic = 'payments';
    this.handlers = new Map();
    this.processedIdempotencyKeys = new Set();
    this.paymentStates = new Map(); // paymentId -> state
    this.processedMessages = [];
    this.duplicatesSkipped = 0;
  }

  async initialize() {
    this.broker.createConsumerGroup(this.groupId);
    this.broker.subscribe(this.groupId, this.topic);
  }

  on(eventType, handler) {
    this.handlers.set(eventType, handler);
  }

  /**
   * Process with idempotency check
   */
  async processMessage(message) {
    try {
      const event = JSON.parse(message.value);
      const idempotencyKey = event.idempotencyKey || message.headers['idempotency-key'];

      // Idempotency check
      if (idempotencyKey && this.processedIdempotencyKeys.has(idempotencyKey)) {
        this.duplicatesSkipped++;
        return { success: true, skipped: true, reason: 'duplicate' };
      }

      // Validate state transition
      if (event.data?.paymentId) {
        const validTransition = this._validateStateTransition(
          event.data.paymentId,
          event.eventType
        );
        if (!validTransition.valid) {
          return { success: false, error: new Error(validTransition.reason) };
        }
      }

      const handler = this.handlers.get(event.eventType);
      if (handler) {
        await handler(event, message);

        // Mark as processed
        if (idempotencyKey) {
          this.processedIdempotencyKeys.add(idempotencyKey);
        }

        // Update state
        if (event.data?.paymentId) {
          this._updateState(event.data.paymentId, event.data.status);
        }

        this.processedMessages.push({
          messageId: message.messageId,
          eventType: event.eventType,
          paymentId: event.data?.paymentId
        });
      }

      return { success: true, event };
    } catch (error) {
      return { success: false, error };
    }
  }

  /**
   * Validate payment state machine transitions
   */
  _validateStateTransition(paymentId, eventType) {
    const currentState = this.paymentStates.get(paymentId) || 'NONE';

    const validTransitions = {
      'NONE': ['PAYMENT_INITIATED'],
      'INITIATED': ['PAYMENT_AUTHORIZED', 'PAYMENT_FAILED'],
      'AUTHORIZED': ['PAYMENT_CAPTURED', 'PAYMENT_FAILED', 'REFUND_INITIATED'],
      'CAPTURED': ['REFUND_INITIATED'],
      'REFUND_INITIATED': ['REFUND_COMPLETED'],
      'FAILED': ['PAYMENT_INITIATED'], // Can retry
      'REFUNDED': []
    };

    const allowed = validTransitions[currentState] || [];
    if (!allowed.includes(eventType) && currentState !== 'NONE') {
      return {
        valid: false,
        reason: `Invalid transition from ${currentState} via ${eventType}`
      };
    }

    return { valid: true };
  }

  _updateState(paymentId, status) {
    this.paymentStates.set(paymentId, status);
  }

  async consume(options = {}) {
    const messages = this.broker.consume(this.groupId, this.topic, options);
    const results = [];

    for (const message of messages) {
      const result = await this.processMessage(message);
      results.push({ message, result });
    }

    return results;
  }

  getPaymentState(paymentId) {
    return this.paymentStates.get(paymentId);
  }

  getStats() {
    return {
      processed: this.processedMessages.length,
      duplicatesSkipped: this.duplicatesSkipped,
      activePayments: this.paymentStates.size
    };
  }

  reset() {
    this.processedMessages = [];
    this.processedIdempotencyKeys.clear();
    this.paymentStates.clear();
    this.duplicatesSkipped = 0;
    this.handlers.clear();
  }
}

module.exports = { PaymentConsumer };
