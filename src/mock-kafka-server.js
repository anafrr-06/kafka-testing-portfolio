/**
 * Mock Kafka Server
 *
 * Simulates Kafka broker behavior for testing without requiring
 * actual Kafka infrastructure. Demonstrates understanding of
 * Kafka concepts: topics, partitions, consumer groups, offsets.
 */

class MockKafkaBroker {
  constructor() {
    this.topics = new Map();
    this.consumerGroups = new Map();
    this.schemas = new Map();
    this.messageIdCounter = 0;
  }

  // Topic Management
  createTopic(name, partitions = 3, replicationFactor = 1) {
    if (this.topics.has(name)) {
      throw new Error(`Topic '${name}' already exists`);
    }

    const topic = {
      name,
      partitions: Array.from({ length: partitions }, (_, i) => ({
        id: i,
        messages: [],
        highWatermark: 0
      })),
      replicationFactor,
      config: {
        'retention.ms': 604800000, // 7 days
        'cleanup.policy': 'delete'
      },
      createdAt: new Date()
    };

    this.topics.set(name, topic);
    return topic;
  }

  deleteTopic(name) {
    if (!this.topics.has(name)) {
      throw new Error(`Topic '${name}' does not exist`);
    }
    this.topics.delete(name);
  }

  listTopics() {
    return Array.from(this.topics.keys());
  }

  getTopicMetadata(name) {
    const topic = this.topics.get(name);
    if (!topic) {
      throw new Error(`Topic '${name}' does not exist`);
    }
    return {
      name: topic.name,
      partitions: topic.partitions.length,
      replicationFactor: topic.replicationFactor,
      messageCount: topic.partitions.reduce((sum, p) => sum + p.messages.length, 0)
    };
  }

  // Producer Operations
  produce(topic, messages, options = {}) {
    const topicData = this.topics.get(topic);
    if (!topicData) {
      throw new Error(`Topic '${topic}' does not exist`);
    }

    const results = [];
    const messagesArray = Array.isArray(messages) ? messages : [messages];

    for (const msg of messagesArray) {
      // Validate against schema if registered
      if (this.schemas.has(topic)) {
        const validation = this.validateSchema(topic, msg.value);
        if (!validation.valid) {
          throw new Error(`Schema validation failed: ${validation.errors.join(', ')}`);
        }
      }

      // Determine partition (by key hash or round-robin)
      let partition;
      if (msg.key) {
        partition = this.hashKey(msg.key) % topicData.partitions.length;
      } else {
        partition = options.partition ?? Math.floor(Math.random() * topicData.partitions.length);
      }

      const offset = topicData.partitions[partition].highWatermark++;
      const record = {
        topic,
        partition,
        offset,
        key: msg.key || null,
        value: msg.value,
        headers: msg.headers || {},
        timestamp: Date.now(),
        messageId: ++this.messageIdCounter
      };

      topicData.partitions[partition].messages.push(record);
      results.push({ partition, offset, messageId: record.messageId });
    }

    return results;
  }

  // Consumer Operations
  createConsumerGroup(groupId) {
    if (!this.consumerGroups.has(groupId)) {
      this.consumerGroups.set(groupId, {
        groupId,
        members: [],
        offsets: new Map(), // topic:partition -> offset
        createdAt: new Date()
      });
    }
    return this.consumerGroups.get(groupId);
  }

  subscribe(groupId, topics) {
    const group = this.consumerGroups.get(groupId);
    if (!group) {
      throw new Error(`Consumer group '${groupId}' does not exist`);
    }

    const topicsArray = Array.isArray(topics) ? topics : [topics];
    for (const topic of topicsArray) {
      if (!this.topics.has(topic)) {
        throw new Error(`Topic '${topic}' does not exist`);
      }

      const topicData = this.topics.get(topic);
      // Initialize offsets for each partition
      for (let i = 0; i < topicData.partitions.length; i++) {
        const key = `${topic}:${i}`;
        if (!group.offsets.has(key)) {
          group.offsets.set(key, 0);
        }
      }
    }
  }

  consume(groupId, topic, options = {}) {
    const group = this.consumerGroups.get(groupId);
    if (!group) {
      throw new Error(`Consumer group '${groupId}' does not exist`);
    }

    const topicData = this.topics.get(topic);
    if (!topicData) {
      throw new Error(`Topic '${topic}' does not exist`);
    }

    const maxMessages = options.maxMessages || 10;
    const messages = [];

    for (const partition of topicData.partitions) {
      const offsetKey = `${topic}:${partition.id}`;
      const currentOffset = group.offsets.get(offsetKey) || 0;

      const partitionMessages = partition.messages
        .filter(m => m.offset >= currentOffset)
        .slice(0, maxMessages - messages.length);

      messages.push(...partitionMessages);

      if (partitionMessages.length > 0) {
        const lastOffset = partitionMessages[partitionMessages.length - 1].offset;
        group.offsets.set(offsetKey, lastOffset + 1);
      }

      if (messages.length >= maxMessages) break;
    }

    return messages;
  }

  // Commit offset manually
  commitOffset(groupId, topic, partition, offset) {
    const group = this.consumerGroups.get(groupId);
    if (!group) {
      throw new Error(`Consumer group '${groupId}' does not exist`);
    }

    const key = `${topic}:${partition}`;
    group.offsets.set(key, offset);
  }

  // Seek to specific offset
  seek(groupId, topic, partition, offset) {
    const group = this.consumerGroups.get(groupId);
    if (!group) {
      throw new Error(`Consumer group '${groupId}' does not exist`);
    }

    const key = `${topic}:${partition}`;
    group.offsets.set(key, offset);
  }

  // Schema Registry Operations
  registerSchema(topic, schema) {
    this.schemas.set(topic, {
      schema,
      version: (this.schemas.get(topic)?.version || 0) + 1,
      registeredAt: new Date()
    });
    return this.schemas.get(topic);
  }

  getSchema(topic) {
    return this.schemas.get(topic);
  }

  validateSchema(topic, data) {
    const schemaInfo = this.schemas.get(topic);
    if (!schemaInfo) {
      return { valid: true, errors: [] };
    }

    const Ajv = require('ajv');
    const addFormats = require('ajv-formats');
    const ajv = new Ajv({ allErrors: true });
    addFormats(ajv);
    const validate = ajv.compile(schemaInfo.schema);

    let dataToValidate = data;
    if (typeof data === 'string') {
      try {
        dataToValidate = JSON.parse(data);
      } catch (e) {
        return { valid: false, errors: ['Invalid JSON'] };
      }
    }

    const valid = validate(dataToValidate);
    return {
      valid,
      errors: validate.errors ? validate.errors.map(e => e.message) : []
    };
  }

  // Utility
  hashKey(key) {
    let hash = 0;
    const str = String(key);
    for (let i = 0; i < str.length; i++) {
      const char = str.charCodeAt(i);
      hash = ((hash << 5) - hash) + char;
      hash = hash & hash;
    }
    return Math.abs(hash);
  }

  // Get lag for consumer group
  getConsumerLag(groupId, topic) {
    const group = this.consumerGroups.get(groupId);
    const topicData = this.topics.get(topic);

    if (!group || !topicData) return null;

    let totalLag = 0;
    for (const partition of topicData.partitions) {
      const offsetKey = `${topic}:${partition.id}`;
      const currentOffset = group.offsets.get(offsetKey) || 0;
      totalLag += partition.highWatermark - currentOffset;
    }

    return totalLag;
  }

  // Reset for testing
  reset() {
    this.topics.clear();
    this.consumerGroups.clear();
    this.schemas.clear();
    this.messageIdCounter = 0;
  }
}

// Singleton instance
const broker = new MockKafkaBroker();

module.exports = { MockKafkaBroker, broker };
