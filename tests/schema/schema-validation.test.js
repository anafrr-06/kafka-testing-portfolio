/**
 * Schema Validation Tests
 *
 * Tests for Kafka Schema Registry functionality:
 * - Schema registration
 * - Message validation
 * - Schema evolution
 * - Backward/forward compatibility
 */

const { MockKafkaBroker } = require('../../src/mock-kafka-server');

describe('Schema Registry Tests', () => {
  let broker;

  beforeEach(() => {
    broker = new MockKafkaBroker();
    broker.createTopic('orders', 3);
  });

  afterEach(() => {
    broker.reset();
  });

  describe('Schema Registration', () => {
    test('should register schema for topic', () => {
      const orderSchema = {
        type: 'object',
        required: ['eventType', 'data'],
        properties: {
          eventType: { type: 'string' },
          eventId: { type: 'string' },
          timestamp: { type: 'string' },
          data: { type: 'object' }
        }
      };

      const result = broker.registerSchema('orders', orderSchema);

      expect(result.version).toBe(1);
      expect(result.schema).toEqual(orderSchema);
      expect(result.registeredAt).toBeDefined();
    });

    test('should increment version on schema update', () => {
      const v1Schema = {
        type: 'object',
        properties: { name: { type: 'string' } }
      };

      const v2Schema = {
        type: 'object',
        properties: {
          name: { type: 'string' },
          email: { type: 'string' }
        }
      };

      broker.registerSchema('orders', v1Schema);
      const result = broker.registerSchema('orders', v2Schema);

      expect(result.version).toBe(2);
    });

    test('should retrieve registered schema', () => {
      const schema = {
        type: 'object',
        properties: { id: { type: 'string' } }
      };

      broker.registerSchema('orders', schema);
      const retrieved = broker.getSchema('orders');

      expect(retrieved.schema).toEqual(schema);
    });

    test('should return undefined for unregistered topic', () => {
      const schema = broker.getSchema('nonexistent');
      expect(schema).toBeUndefined();
    });
  });

  describe('Message Validation', () => {
    beforeEach(() => {
      const orderEventSchema = {
        type: 'object',
        required: ['eventType', 'eventId', 'data'],
        properties: {
          eventType: {
            type: 'string',
            enum: ['ORDER_CREATED', 'ORDER_UPDATED', 'ORDER_CANCELLED', 'ORDER_SHIPPED']
          },
          eventId: { type: 'string', minLength: 1 },
          timestamp: { type: 'string', format: 'date-time' },
          data: {
            type: 'object',
            required: ['orderId', 'customerId'],
            properties: {
              orderId: { type: 'string' },
              customerId: { type: 'string' },
              totalAmount: { type: 'number', minimum: 0 },
              status: { type: 'string' }
            }
          }
        },
        additionalProperties: false
      };

      broker.registerSchema('orders', orderEventSchema);
    });

    test('should validate correct message', () => {
      const validMessage = {
        eventType: 'ORDER_CREATED',
        eventId: 'evt-123',
        timestamp: '2024-01-15T10:00:00Z',
        data: {
          orderId: 'ORD-001',
          customerId: 'CUST-001',
          totalAmount: 99.99,
          status: 'CREATED'
        }
      };

      const result = broker.validateSchema('orders', validMessage);

      expect(result.valid).toBe(true);
      expect(result.errors).toHaveLength(0);
    });

    test('should reject message missing required fields', () => {
      const invalidMessage = {
        eventType: 'ORDER_CREATED',
        // Missing eventId and data
      };

      const result = broker.validateSchema('orders', invalidMessage);

      expect(result.valid).toBe(false);
      expect(result.errors.length).toBeGreaterThan(0);
    });

    test('should reject message with invalid event type', () => {
      const invalidMessage = {
        eventType: 'INVALID_TYPE',
        eventId: 'evt-123',
        data: {
          orderId: 'ORD-001',
          customerId: 'CUST-001'
        }
      };

      const result = broker.validateSchema('orders', invalidMessage);

      expect(result.valid).toBe(false);
    });

    test('should reject negative amounts', () => {
      const invalidMessage = {
        eventType: 'ORDER_CREATED',
        eventId: 'evt-123',
        data: {
          orderId: 'ORD-001',
          customerId: 'CUST-001',
          totalAmount: -50 // Invalid: negative
        }
      };

      const result = broker.validateSchema('orders', invalidMessage);

      expect(result.valid).toBe(false);
    });

    test('should reject additional properties', () => {
      const invalidMessage = {
        eventType: 'ORDER_CREATED',
        eventId: 'evt-123',
        data: {
          orderId: 'ORD-001',
          customerId: 'CUST-001'
        },
        extraField: 'not allowed'
      };

      const result = broker.validateSchema('orders', invalidMessage);

      expect(result.valid).toBe(false);
    });

    test('should validate JSON string messages', () => {
      const validMessage = JSON.stringify({
        eventType: 'ORDER_CREATED',
        eventId: 'evt-123',
        data: {
          orderId: 'ORD-001',
          customerId: 'CUST-001'
        }
      });

      const result = broker.validateSchema('orders', validMessage);

      expect(result.valid).toBe(true);
    });

    test('should reject invalid JSON strings', () => {
      const invalidJson = '{ invalid json }';

      const result = broker.validateSchema('orders', invalidJson);

      expect(result.valid).toBe(false);
      expect(result.errors).toContain('Invalid JSON');
    });

    test('should pass validation when no schema registered', () => {
      broker.createTopic('no-schema-topic', 1);

      const result = broker.validateSchema('no-schema-topic', { any: 'data' });

      expect(result.valid).toBe(true);
    });
  });

  describe('Schema Enforcement on Produce', () => {
    test('should reject invalid messages on produce', () => {
      const strictSchema = {
        type: 'object',
        required: ['id', 'type'],
        properties: {
          id: { type: 'string' },
          type: { type: 'string' }
        }
      };

      broker.registerSchema('orders', strictSchema);

      expect(() => {
        broker.produce('orders', {
          value: JSON.stringify({ invalid: 'message' })
        });
      }).toThrow('Schema validation failed');
    });

    test('should accept valid messages on produce', () => {
      const schema = {
        type: 'object',
        required: ['id'],
        properties: {
          id: { type: 'string' }
        }
      };

      broker.registerSchema('orders', schema);

      expect(() => {
        broker.produce('orders', {
          value: JSON.stringify({ id: 'test-123' })
        });
      }).not.toThrow();
    });
  });

  describe('Complex Schema Validation', () => {
    test('should validate nested objects', () => {
      const nestedSchema = {
        type: 'object',
        properties: {
          order: {
            type: 'object',
            required: ['items'],
            properties: {
              items: {
                type: 'array',
                items: {
                  type: 'object',
                  required: ['productId', 'quantity'],
                  properties: {
                    productId: { type: 'string' },
                    quantity: { type: 'integer', minimum: 1 },
                    price: { type: 'number' }
                  }
                }
              }
            }
          }
        }
      };

      broker.registerSchema('orders', nestedSchema);

      const validNested = {
        order: {
          items: [
            { productId: 'P1', quantity: 2, price: 29.99 },
            { productId: 'P2', quantity: 1, price: 49.99 }
          ]
        }
      };

      const result = broker.validateSchema('orders', validNested);
      expect(result.valid).toBe(true);
    });

    test('should reject invalid nested items', () => {
      const nestedSchema = {
        type: 'object',
        properties: {
          items: {
            type: 'array',
            items: {
              type: 'object',
              required: ['quantity'],
              properties: {
                quantity: { type: 'integer', minimum: 1 }
              }
            }
          }
        }
      };

      broker.registerSchema('orders', nestedSchema);

      const invalidNested = {
        items: [
          { quantity: 0 } // Invalid: minimum is 1
        ]
      };

      const result = broker.validateSchema('orders', invalidNested);
      expect(result.valid).toBe(false);
    });

    test('should validate array length constraints', () => {
      const arraySchema = {
        type: 'object',
        properties: {
          tags: {
            type: 'array',
            minItems: 1,
            maxItems: 5,
            items: { type: 'string' }
          }
        }
      };

      broker.registerSchema('orders', arraySchema);

      // Valid: 3 items
      expect(broker.validateSchema('orders', { tags: ['a', 'b', 'c'] }).valid).toBe(true);

      // Invalid: 0 items
      expect(broker.validateSchema('orders', { tags: [] }).valid).toBe(false);

      // Invalid: 6 items
      expect(broker.validateSchema('orders', { tags: ['a', 'b', 'c', 'd', 'e', 'f'] }).valid).toBe(false);
    });

    test('should validate string patterns', () => {
      const patternSchema = {
        type: 'object',
        properties: {
          email: {
            type: 'string',
            pattern: '^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\.[a-zA-Z]{2,}$'
          },
          orderId: {
            type: 'string',
            pattern: '^ORD-[0-9]{6}$'
          }
        }
      };

      broker.registerSchema('orders', patternSchema);

      // Valid
      expect(broker.validateSchema('orders', {
        email: 'test@example.com',
        orderId: 'ORD-123456'
      }).valid).toBe(true);

      // Invalid email
      expect(broker.validateSchema('orders', {
        email: 'not-an-email',
        orderId: 'ORD-123456'
      }).valid).toBe(false);

      // Invalid orderId format
      expect(broker.validateSchema('orders', {
        email: 'test@example.com',
        orderId: 'ORDER-123'
      }).valid).toBe(false);
    });
  });

  describe('Schema Evolution Compatibility', () => {
    test('should support backward compatible changes (adding optional field)', () => {
      // V1 schema
      const v1 = {
        type: 'object',
        required: ['id'],
        properties: {
          id: { type: 'string' }
        }
      };

      broker.registerSchema('orders', v1);

      // V2 schema with new optional field (backward compatible)
      const v2 = {
        type: 'object',
        required: ['id'],
        properties: {
          id: { type: 'string' },
          newField: { type: 'string' } // Optional new field
        }
      };

      broker.registerSchema('orders', v2);

      // Old message (V1) should still be valid
      const v1Message = { id: 'test-123' };
      expect(broker.validateSchema('orders', v1Message).valid).toBe(true);

      // New message (V2) should also be valid
      const v2Message = { id: 'test-123', newField: 'value' };
      expect(broker.validateSchema('orders', v2Message).valid).toBe(true);
    });

    test('should detect breaking changes (adding required field)', () => {
      // V1 schema
      const v1 = {
        type: 'object',
        required: ['id'],
        properties: {
          id: { type: 'string' }
        }
      };

      broker.registerSchema('orders', v1);

      // V2 with new REQUIRED field (breaking change)
      const v2 = {
        type: 'object',
        required: ['id', 'newRequired'],
        properties: {
          id: { type: 'string' },
          newRequired: { type: 'string' }
        }
      };

      broker.registerSchema('orders', v2);

      // Old message (V1) would now be invalid
      const v1Message = { id: 'test-123' };
      expect(broker.validateSchema('orders', v1Message).valid).toBe(false);
    });
  });
});
