/**
 * Order Event Consumer
 *
 * Consumes order events from Kafka topics.
 * Demonstrates: consumer groups, offset management,
 * message processing, and error handling.
 */

class OrderConsumer {
  constructor(broker, groupId = 'order-processor-group') {
    this.broker = broker;
    this.groupId = groupId;
    this.topic = 'orders';
    this.handlers = new Map();
    this.processedMessages = [];
    this.errorMessages = [];
    this.isRunning = false;
  }

  async initialize() {
    this.broker.createConsumerGroup(this.groupId);
    this.broker.subscribe(this.groupId, this.topic);
  }

  /**
   * Register event handler
   */
  on(eventType, handler) {
    this.handlers.set(eventType, handler);
  }

  /**
   * Process a single message
   */
  async processMessage(message) {
    try {
      const event = JSON.parse(message.value);
      const handler = this.handlers.get(event.eventType);

      if (handler) {
        await handler(event, message);
        this.processedMessages.push({
          messageId: message.messageId,
          eventType: event.eventType,
          processedAt: new Date().toISOString(),
          success: true
        });
        return { success: true, event };
      } else {
        // No handler registered
        this.processedMessages.push({
          messageId: message.messageId,
          eventType: event.eventType,
          processedAt: new Date().toISOString(),
          success: true,
          skipped: true
        });
        return { success: true, skipped: true, event };
      }
    } catch (error) {
      this.errorMessages.push({
        messageId: message.messageId,
        error: error.message,
        failedAt: new Date().toISOString()
      });
      return { success: false, error };
    }
  }

  /**
   * Consume messages (poll-based)
   */
  async consume(options = {}) {
    const maxMessages = options.maxMessages || 10;
    const messages = this.broker.consume(this.groupId, this.topic, { maxMessages });

    const results = [];
    for (const message of messages) {
      const result = await this.processMessage(message);
      results.push({ message, result });
    }

    return results;
  }

  /**
   * Start continuous consumption
   */
  async start(options = {}) {
    this.isRunning = true;
    const pollInterval = options.pollInterval || 100;
    const maxIterations = options.maxIterations || Infinity;

    let iterations = 0;
    while (this.isRunning && iterations < maxIterations) {
      await this.consume(options);
      await new Promise(resolve => setTimeout(resolve, pollInterval));
      iterations++;
    }
  }

  /**
   * Stop consumption
   */
  stop() {
    this.isRunning = false;
  }

  /**
   * Seek to beginning of topic
   */
  seekToBeginning() {
    const topicData = this.broker.topics.get(this.topic);
    if (topicData) {
      for (let i = 0; i < topicData.partitions.length; i++) {
        this.broker.seek(this.groupId, this.topic, i, 0);
      }
    }
  }

  /**
   * Seek to end of topic
   */
  seekToEnd() {
    const topicData = this.broker.topics.get(this.topic);
    if (topicData) {
      for (const partition of topicData.partitions) {
        this.broker.seek(this.groupId, this.topic, partition.id, partition.highWatermark);
      }
    }
  }

  /**
   * Get current lag
   */
  getLag() {
    return this.broker.getConsumerLag(this.groupId, this.topic);
  }

  /**
   * Get processing statistics
   */
  getStats() {
    return {
      processed: this.processedMessages.length,
      errors: this.errorMessages.length,
      successRate: this.processedMessages.length /
        (this.processedMessages.length + this.errorMessages.length) || 0,
      lag: this.getLag()
    };
  }

  /**
   * Reset state for testing
   */
  reset() {
    this.processedMessages = [];
    this.errorMessages = [];
    this.handlers.clear();
  }
}

module.exports = { OrderConsumer };
