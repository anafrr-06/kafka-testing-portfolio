/**
 * Order Event Producer
 *
 * Produces order-related events to Kafka topics.
 * Demonstrates: message formatting, key-based partitioning,
 * headers, and error handling.
 */

const { v4: uuidv4 } = require('uuid');

class OrderProducer {
  constructor(broker) {
    this.broker = broker;
    this.topic = 'orders';
    this.dlqTopic = 'orders-dlq'; // Dead Letter Queue
  }

  async initialize() {
    // Create topics if they don't exist
    try {
      this.broker.createTopic(this.topic, 6); // 6 partitions for orders
    } catch (e) {
      // Topic might already exist
    }

    try {
      this.broker.createTopic(this.dlqTopic, 1);
    } catch (e) {
      // DLQ might already exist
    }
  }

  /**
   * Produce order created event
   */
  produceOrderCreated(order) {
    const event = {
      eventType: 'ORDER_CREATED',
      eventId: uuidv4(),
      timestamp: new Date().toISOString(),
      data: {
        orderId: order.orderId || uuidv4(),
        customerId: order.customerId,
        items: order.items,
        totalAmount: order.totalAmount,
        currency: order.currency || 'USD',
        status: 'CREATED'
      }
    };

    return this.broker.produce(this.topic, {
      key: event.data.customerId, // Partition by customer for ordering
      value: JSON.stringify(event),
      headers: {
        'event-type': 'ORDER_CREATED',
        'correlation-id': event.eventId,
        'source': 'order-service'
      }
    });
  }

  /**
   * Produce order updated event
   */
  produceOrderUpdated(orderId, customerId, updates) {
    const event = {
      eventType: 'ORDER_UPDATED',
      eventId: uuidv4(),
      timestamp: new Date().toISOString(),
      data: {
        orderId,
        customerId,
        updates,
        status: updates.status || 'UPDATED'
      }
    };

    return this.broker.produce(this.topic, {
      key: customerId,
      value: JSON.stringify(event),
      headers: {
        'event-type': 'ORDER_UPDATED',
        'correlation-id': event.eventId,
        'source': 'order-service'
      }
    });
  }

  /**
   * Produce order cancelled event
   */
  produceOrderCancelled(orderId, customerId, reason) {
    const event = {
      eventType: 'ORDER_CANCELLED',
      eventId: uuidv4(),
      timestamp: new Date().toISOString(),
      data: {
        orderId,
        customerId,
        reason,
        status: 'CANCELLED',
        cancelledAt: new Date().toISOString()
      }
    };

    return this.broker.produce(this.topic, {
      key: customerId,
      value: JSON.stringify(event),
      headers: {
        'event-type': 'ORDER_CANCELLED',
        'correlation-id': event.eventId,
        'source': 'order-service'
      }
    });
  }

  /**
   * Produce order shipped event
   */
  produceOrderShipped(orderId, customerId, shippingInfo) {
    const event = {
      eventType: 'ORDER_SHIPPED',
      eventId: uuidv4(),
      timestamp: new Date().toISOString(),
      data: {
        orderId,
        customerId,
        status: 'SHIPPED',
        shipping: {
          carrier: shippingInfo.carrier,
          trackingNumber: shippingInfo.trackingNumber,
          estimatedDelivery: shippingInfo.estimatedDelivery,
          shippedAt: new Date().toISOString()
        }
      }
    };

    return this.broker.produce(this.topic, {
      key: customerId,
      value: JSON.stringify(event),
      headers: {
        'event-type': 'ORDER_SHIPPED',
        'correlation-id': event.eventId,
        'source': 'shipping-service'
      }
    });
  }

  /**
   * Send to Dead Letter Queue
   */
  sendToDLQ(originalMessage, error) {
    const dlqEvent = {
      originalMessage,
      error: {
        message: error.message,
        stack: error.stack,
        timestamp: new Date().toISOString()
      },
      retryCount: (originalMessage.retryCount || 0) + 1
    };

    return this.broker.produce(this.dlqTopic, {
      key: originalMessage.key,
      value: JSON.stringify(dlqEvent),
      headers: {
        'original-topic': this.topic,
        'error-type': error.name || 'Error'
      }
    });
  }

  /**
   * Batch produce multiple orders
   */
  produceBatch(orders) {
    const messages = orders.map(order => ({
      key: order.customerId,
      value: JSON.stringify({
        eventType: 'ORDER_CREATED',
        eventId: uuidv4(),
        timestamp: new Date().toISOString(),
        data: order
      }),
      headers: {
        'event-type': 'ORDER_CREATED',
        'batch': 'true'
      }
    }));

    return this.broker.produce(this.topic, messages);
  }
}

module.exports = { OrderProducer };
