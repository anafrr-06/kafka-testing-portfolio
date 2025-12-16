/**
 * Inventory Event Producer
 *
 * Produces inventory-related events demonstrating:
 * - Stock level changes
 * - Reservation patterns
 * - Low stock alerts
 * - Warehouse events
 */

const { v4: uuidv4 } = require('uuid');

class InventoryProducer {
  constructor(broker) {
    this.broker = broker;
    this.topic = 'inventory';
    this.alertTopic = 'inventory-alerts';
  }

  async initialize() {
    try {
      this.broker.createTopic(this.topic, 3);
    } catch (e) { /* exists */ }

    try {
      this.broker.createTopic(this.alertTopic, 1);
    } catch (e) { /* exists */ }
  }

  /**
   * Stock reserved for order
   */
  produceStockReserved(reservation) {
    const event = {
      eventType: 'STOCK_RESERVED',
      eventId: uuidv4(),
      timestamp: new Date().toISOString(),
      data: {
        reservationId: reservation.reservationId || uuidv4(),
        orderId: reservation.orderId,
        productId: reservation.productId,
        warehouseId: reservation.warehouseId,
        quantity: reservation.quantity,
        expiresAt: new Date(Date.now() + 15 * 60 * 1000).toISOString(), // 15 min
        status: 'RESERVED'
      }
    };

    return this.broker.produce(this.topic, {
      key: reservation.productId, // Partition by product
      value: JSON.stringify(event),
      headers: { 'event-type': 'STOCK_RESERVED' }
    });
  }

  /**
   * Stock reservation confirmed (order completed)
   */
  produceReservationConfirmed(reservationId, productId) {
    const event = {
      eventType: 'RESERVATION_CONFIRMED',
      eventId: uuidv4(),
      timestamp: new Date().toISOString(),
      data: {
        reservationId,
        productId,
        confirmedAt: new Date().toISOString(),
        status: 'CONFIRMED'
      }
    };

    return this.broker.produce(this.topic, {
      key: productId,
      value: JSON.stringify(event),
      headers: { 'event-type': 'RESERVATION_CONFIRMED' }
    });
  }

  /**
   * Stock reservation cancelled
   */
  produceReservationCancelled(reservationId, productId, reason) {
    const event = {
      eventType: 'RESERVATION_CANCELLED',
      eventId: uuidv4(),
      timestamp: new Date().toISOString(),
      data: {
        reservationId,
        productId,
        reason,
        cancelledAt: new Date().toISOString(),
        status: 'CANCELLED'
      }
    };

    return this.broker.produce(this.topic, {
      key: productId,
      value: JSON.stringify(event),
      headers: { 'event-type': 'RESERVATION_CANCELLED' }
    });
  }

  /**
   * Stock level updated
   */
  produceStockUpdated(update) {
    const event = {
      eventType: 'STOCK_UPDATED',
      eventId: uuidv4(),
      timestamp: new Date().toISOString(),
      data: {
        productId: update.productId,
        warehouseId: update.warehouseId,
        previousQuantity: update.previousQuantity,
        newQuantity: update.newQuantity,
        changeType: update.changeType, // 'SALE', 'RETURN', 'RESTOCK', 'ADJUSTMENT'
        reference: update.reference
      }
    };

    // Check for low stock alert
    if (update.newQuantity <= (update.threshold || 10)) {
      this.produceLowStockAlert(update.productId, update.warehouseId, update.newQuantity);
    }

    return this.broker.produce(this.topic, {
      key: update.productId,
      value: JSON.stringify(event),
      headers: { 'event-type': 'STOCK_UPDATED' }
    });
  }

  /**
   * Low stock alert
   */
  produceLowStockAlert(productId, warehouseId, currentQuantity) {
    const event = {
      eventType: 'LOW_STOCK_ALERT',
      eventId: uuidv4(),
      timestamp: new Date().toISOString(),
      priority: currentQuantity === 0 ? 'CRITICAL' : 'WARNING',
      data: {
        productId,
        warehouseId,
        currentQuantity,
        alertedAt: new Date().toISOString()
      }
    };

    return this.broker.produce(this.alertTopic, {
      key: productId,
      value: JSON.stringify(event),
      headers: {
        'event-type': 'LOW_STOCK_ALERT',
        'priority': event.priority
      }
    });
  }

  /**
   * Stock replenished
   */
  produceStockReplenished(replenishment) {
    const event = {
      eventType: 'STOCK_REPLENISHED',
      eventId: uuidv4(),
      timestamp: new Date().toISOString(),
      data: {
        productId: replenishment.productId,
        warehouseId: replenishment.warehouseId,
        quantity: replenishment.quantity,
        supplier: replenishment.supplier,
        purchaseOrderId: replenishment.purchaseOrderId,
        receivedAt: new Date().toISOString()
      }
    };

    return this.broker.produce(this.topic, {
      key: replenishment.productId,
      value: JSON.stringify(event),
      headers: { 'event-type': 'STOCK_REPLENISHED' }
    });
  }
}

module.exports = { InventoryProducer };
