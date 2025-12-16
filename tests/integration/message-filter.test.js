/**
 * Message Filter Tests
 *
 * Tests for message filtering capabilities:
 * - Event type filtering
 * - Header filtering
 * - Content filtering
 * - Pattern matching
 */

const { MessageFilter } = require('../../src/utils/message-filter');

describe('Message Filter Tests', () => {
  let filter;

  const createMessage = (eventType, data = {}, headers = {}) => ({
    key: data.key || 'default-key',
    value: JSON.stringify({
      eventType,
      timestamp: new Date().toISOString(),
      data
    }),
    headers,
    timestamp: Date.now()
  });

  beforeEach(() => {
    filter = new MessageFilter();
  });

  describe('Event Type Filtering', () => {
    test('should filter by single event type', () => {
      filter.byEventType('ORDER_CREATED');

      const messages = [
        createMessage('ORDER_CREATED', { orderId: '1' }),
        createMessage('ORDER_UPDATED', { orderId: '2' }),
        createMessage('ORDER_CREATED', { orderId: '3' })
      ];

      const result = filter.apply(messages);

      expect(result).toHaveLength(2);
    });

    test('should filter by multiple event types', () => {
      filter.byEventType('ORDER_CREATED', 'ORDER_SHIPPED');

      const messages = [
        createMessage('ORDER_CREATED', {}),
        createMessage('ORDER_UPDATED', {}),
        createMessage('ORDER_SHIPPED', {}),
        createMessage('ORDER_CANCELLED', {})
      ];

      const result = filter.apply(messages);

      expect(result).toHaveLength(2);
    });

    test('should return empty array if no matches', () => {
      filter.byEventType('PAYMENT_FAILED');

      const messages = [
        createMessage('ORDER_CREATED', {}),
        createMessage('ORDER_UPDATED', {})
      ];

      const result = filter.apply(messages);

      expect(result).toHaveLength(0);
    });
  });

  describe('Header Filtering', () => {
    test('should filter by header value', () => {
      filter.byHeader('priority', 'HIGH');

      const messages = [
        createMessage('EVENT_1', {}, { priority: 'HIGH' }),
        createMessage('EVENT_2', {}, { priority: 'LOW' }),
        createMessage('EVENT_3', {}, { priority: 'HIGH' })
      ];

      const result = filter.apply(messages);

      expect(result).toHaveLength(2);
    });

    test('should filter by multiple allowed header values', () => {
      filter.byHeader('source', 'web', 'mobile');

      const messages = [
        createMessage('E1', {}, { source: 'web' }),
        createMessage('E2', {}, { source: 'api' }),
        createMessage('E3', {}, { source: 'mobile' })
      ];

      const result = filter.apply(messages);

      expect(result).toHaveLength(2);
    });
  });

  describe('Key Pattern Filtering', () => {
    test('should filter by key pattern', () => {
      filter.byKeyPattern('^order-');

      const messages = [
        createMessage('E1', { key: 'order-123' }),
        createMessage('E2', { key: 'payment-456' }),
        createMessage('E3', { key: 'order-789' })
      ];

      const result = filter.apply(messages);

      expect(result).toHaveLength(2);
    });

    test('should support regex patterns', () => {
      filter.byKeyPattern('CUST-[0-9]{3}');

      const messages = [
        createMessage('E1', { key: 'CUST-001' }),
        createMessage('E2', { key: 'CUST-ABC' }),
        createMessage('E3', { key: 'CUST-999' })
      ];

      const result = filter.apply(messages);

      expect(result).toHaveLength(2);
    });
  });

  describe('Content Filtering', () => {
    test('should filter by nested content value', () => {
      filter.byContent('data.status', 'COMPLETED');

      const messages = [
        createMessage('E1', { status: 'COMPLETED' }),
        createMessage('E2', { status: 'PENDING' }),
        createMessage('E3', { status: 'COMPLETED' })
      ];

      const result = filter.apply(messages);

      expect(result).toHaveLength(2);
    });

    test('should filter by deeply nested values', () => {
      const msg1 = {
        key: 'k1',
        value: JSON.stringify({
          eventType: 'E1',
          data: { order: { shipping: { country: 'US' } } }
        })
      };

      const msg2 = {
        key: 'k2',
        value: JSON.stringify({
          eventType: 'E2',
          data: { order: { shipping: { country: 'UK' } } }
        })
      };

      filter.byContent('data.order.shipping.country', 'US');

      const result = filter.apply([msg1, msg2]);

      expect(result).toHaveLength(1);
    });
  });

  describe('Range Filtering', () => {
    test('should filter by numeric range', () => {
      filter.byRange('data.amount', 50, 150);

      const messages = [
        createMessage('E1', { amount: 25 }),
        createMessage('E2', { amount: 100 }),
        createMessage('E3', { amount: 200 }),
        createMessage('E4', { amount: 75 })
      ];

      const result = filter.apply(messages);

      expect(result).toHaveLength(2); // 100 and 75
    });

    test('should include boundary values', () => {
      filter.byRange('data.quantity', 1, 10);

      const messages = [
        createMessage('E1', { quantity: 1 }),  // Include
        createMessage('E2', { quantity: 10 }), // Include
        createMessage('E3', { quantity: 0 }),  // Exclude
        createMessage('E4', { quantity: 11 })  // Exclude
      ];

      const result = filter.apply(messages);

      expect(result).toHaveLength(2);
    });
  });

  describe('Time Window Filtering', () => {
    test('should filter messages within time window', () => {
      filter.byTimeWindow(5); // Last 5 minutes

      const now = Date.now();
      const messages = [
        {
          key: 'k1',
          value: JSON.stringify({ eventType: 'E1', timestamp: new Date(now - 60000).toISOString() }), // 1 min ago
          timestamp: now - 60000
        },
        {
          key: 'k2',
          value: JSON.stringify({ eventType: 'E2', timestamp: new Date(now - 600000).toISOString() }), // 10 min ago
          timestamp: now - 600000
        }
      ];

      const result = filter.apply(messages);

      expect(result).toHaveLength(1);
    });
  });

  describe('Custom Filtering', () => {
    test('should support custom filter functions', () => {
      filter.custom('even-ids', (message) => {
        const event = JSON.parse(message.value);
        const id = parseInt(event.data.id);
        return id % 2 === 0;
      });

      const messages = [
        createMessage('E1', { id: '1' }),
        createMessage('E2', { id: '2' }),
        createMessage('E3', { id: '3' }),
        createMessage('E4', { id: '4' })
      ];

      const result = filter.apply(messages);

      expect(result).toHaveLength(2);
    });
  });

  describe('Combined Filters', () => {
    test('should apply multiple filters with AND logic', () => {
      filter
        .byEventType('ORDER_CREATED')
        .byHeader('priority', 'HIGH')
        .byRange('data.amount', 100, 1000);

      const messages = [
        createMessage('ORDER_CREATED', { amount: 500 }, { priority: 'HIGH' }), // Match
        createMessage('ORDER_CREATED', { amount: 500 }, { priority: 'LOW' }),  // No - priority
        createMessage('ORDER_UPDATED', { amount: 500 }, { priority: 'HIGH' }), // No - type
        createMessage('ORDER_CREATED', { amount: 50 }, { priority: 'HIGH' })   // No - amount
      ];

      const result = filter.apply(messages);

      expect(result).toHaveLength(1);
    });

    test('should support OR logic with applyAny', () => {
      filter
        .byEventType('PAYMENT_COMPLETED')
        .byHeader('urgent', 'true');

      const messages = [
        createMessage('ORDER_CREATED', {}, { urgent: 'true' }),    // Match - urgent
        createMessage('PAYMENT_COMPLETED', {}, { urgent: 'false' }), // Match - type
        createMessage('ORDER_UPDATED', {}, { urgent: 'false' })    // No match
      ];

      const result = filter.applyAny(messages);

      expect(result).toHaveLength(2);
    });
  });

  describe('Filter Management', () => {
    test('should describe applied filters', () => {
      filter
        .byEventType('ORDER_CREATED', 'ORDER_SHIPPED')
        .byHeader('region', 'US')
        .byRange('data.total', 0, 1000);

      const description = filter.describe();

      expect(description).toContain('eventType in [ORDER_CREATED, ORDER_SHIPPED]');
      expect(description).toContain('header[region] in [US]');
      expect(description).toContain('data.total between 0 and 1000');
    });

    test('should reset filters', () => {
      filter.byEventType('ORDER_CREATED');
      filter.reset();

      const messages = [
        createMessage('ORDER_CREATED', {}),
        createMessage('ORDER_UPDATED', {})
      ];

      const result = filter.apply(messages);

      expect(result).toHaveLength(2); // No filter applied
    });

    test('should clone filter configuration', () => {
      filter.byEventType('ORDER_CREATED');

      const cloned = filter.clone();
      cloned.byHeader('priority', 'HIGH');

      // Original should only have event type filter
      expect(filter.describe()).toHaveLength(1);

      // Clone should have both
      expect(cloned.describe()).toHaveLength(2);
    });
  });
});
