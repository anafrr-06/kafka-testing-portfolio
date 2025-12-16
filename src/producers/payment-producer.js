/**
 * Payment Event Producer
 *
 * Produces payment-related events demonstrating:
 * - Transaction patterns
 * - Idempotency keys
 * - Compensation events (refunds)
 * - Multi-step payment flows
 */

const { v4: uuidv4 } = require('uuid');

class PaymentProducer {
  constructor(broker) {
    this.broker = broker;
    this.topic = 'payments';
    this.dlqTopic = 'payments-dlq';
  }

  async initialize() {
    try {
      this.broker.createTopic(this.topic, 4);
    } catch (e) { /* exists */ }

    try {
      this.broker.createTopic(this.dlqTopic, 1);
    } catch (e) { /* exists */ }
  }

  /**
   * Payment initiated event
   */
  producePaymentInitiated(payment) {
    const event = {
      eventType: 'PAYMENT_INITIATED',
      eventId: uuidv4(),
      idempotencyKey: payment.idempotencyKey || uuidv4(),
      timestamp: new Date().toISOString(),
      data: {
        paymentId: payment.paymentId || uuidv4(),
        orderId: payment.orderId,
        customerId: payment.customerId,
        amount: payment.amount,
        currency: payment.currency || 'USD',
        method: payment.method, // 'card', 'paypal', 'bank_transfer'
        status: 'INITIATED'
      }
    };

    return this.broker.produce(this.topic, {
      key: payment.orderId, // Partition by order for ordering
      value: JSON.stringify(event),
      headers: {
        'event-type': 'PAYMENT_INITIATED',
        'idempotency-key': event.idempotencyKey
      }
    });
  }

  /**
   * Payment authorized event
   */
  producePaymentAuthorized(paymentId, orderId, authorizationCode) {
    const event = {
      eventType: 'PAYMENT_AUTHORIZED',
      eventId: uuidv4(),
      timestamp: new Date().toISOString(),
      data: {
        paymentId,
        orderId,
        authorizationCode,
        authorizedAt: new Date().toISOString(),
        status: 'AUTHORIZED'
      }
    };

    return this.broker.produce(this.topic, {
      key: orderId,
      value: JSON.stringify(event),
      headers: { 'event-type': 'PAYMENT_AUTHORIZED' }
    });
  }

  /**
   * Payment captured event
   */
  producePaymentCaptured(paymentId, orderId, amount) {
    const event = {
      eventType: 'PAYMENT_CAPTURED',
      eventId: uuidv4(),
      timestamp: new Date().toISOString(),
      data: {
        paymentId,
        orderId,
        capturedAmount: amount,
        capturedAt: new Date().toISOString(),
        status: 'CAPTURED'
      }
    };

    return this.broker.produce(this.topic, {
      key: orderId,
      value: JSON.stringify(event),
      headers: { 'event-type': 'PAYMENT_CAPTURED' }
    });
  }

  /**
   * Payment failed event
   */
  producePaymentFailed(paymentId, orderId, errorCode, errorMessage) {
    const event = {
      eventType: 'PAYMENT_FAILED',
      eventId: uuidv4(),
      timestamp: new Date().toISOString(),
      data: {
        paymentId,
        orderId,
        errorCode,
        errorMessage,
        failedAt: new Date().toISOString(),
        status: 'FAILED'
      }
    };

    return this.broker.produce(this.topic, {
      key: orderId,
      value: JSON.stringify(event),
      headers: { 'event-type': 'PAYMENT_FAILED' }
    });
  }

  /**
   * Refund initiated event (compensation)
   */
  produceRefundInitiated(refund) {
    const event = {
      eventType: 'REFUND_INITIATED',
      eventId: uuidv4(),
      timestamp: new Date().toISOString(),
      data: {
        refundId: refund.refundId || uuidv4(),
        originalPaymentId: refund.paymentId,
        orderId: refund.orderId,
        amount: refund.amount,
        reason: refund.reason,
        status: 'REFUND_INITIATED'
      }
    };

    return this.broker.produce(this.topic, {
      key: refund.orderId,
      value: JSON.stringify(event),
      headers: { 'event-type': 'REFUND_INITIATED' }
    });
  }

  /**
   * Refund completed event
   */
  produceRefundCompleted(refundId, orderId) {
    const event = {
      eventType: 'REFUND_COMPLETED',
      eventId: uuidv4(),
      timestamp: new Date().toISOString(),
      data: {
        refundId,
        orderId,
        completedAt: new Date().toISOString(),
        status: 'REFUNDED'
      }
    };

    return this.broker.produce(this.topic, {
      key: orderId,
      value: JSON.stringify(event),
      headers: { 'event-type': 'REFUND_COMPLETED' }
    });
  }
}

module.exports = { PaymentProducer };
