/**
 * Metrics Collector
 *
 * Collects and aggregates Kafka metrics:
 * - Throughput metrics
 * - Latency metrics
 * - Consumer lag
 * - Error rates
 */

class MetricsCollector {
  constructor() {
    this.metrics = {
      producer: {
        messagesProduced: 0,
        bytesProduced: 0,
        produceLatencies: [],
        errorCount: 0,
        byTopic: {}
      },
      consumer: {
        messagesConsumed: 0,
        bytesConsumed: 0,
        processLatencies: [],
        errorCount: 0,
        byTopic: {},
        byGroup: {}
      },
      system: {
        startTime: Date.now(),
        lastResetTime: Date.now()
      }
    };
  }

  // Producer metrics
  recordProduce(topic, messageCount, bytes, latencyMs) {
    this.metrics.producer.messagesProduced += messageCount;
    this.metrics.producer.bytesProduced += bytes;
    this.metrics.producer.produceLatencies.push(latencyMs);

    if (!this.metrics.producer.byTopic[topic]) {
      this.metrics.producer.byTopic[topic] = { count: 0, bytes: 0 };
    }
    this.metrics.producer.byTopic[topic].count += messageCount;
    this.metrics.producer.byTopic[topic].bytes += bytes;
  }

  recordProduceError(topic) {
    this.metrics.producer.errorCount++;
  }

  // Consumer metrics
  recordConsume(topic, groupId, messageCount, bytes, latencyMs) {
    this.metrics.consumer.messagesConsumed += messageCount;
    this.metrics.consumer.bytesConsumed += bytes;
    this.metrics.consumer.processLatencies.push(latencyMs);

    if (!this.metrics.consumer.byTopic[topic]) {
      this.metrics.consumer.byTopic[topic] = { count: 0, bytes: 0 };
    }
    this.metrics.consumer.byTopic[topic].count += messageCount;
    this.metrics.consumer.byTopic[topic].bytes += bytes;

    if (!this.metrics.consumer.byGroup[groupId]) {
      this.metrics.consumer.byGroup[groupId] = { count: 0 };
    }
    this.metrics.consumer.byGroup[groupId].count += messageCount;
  }

  recordConsumeError(topic, groupId) {
    this.metrics.consumer.errorCount++;
  }

  recordLag(groupId, topic, lag) {
    if (!this.metrics.consumer.byGroup[groupId]) {
      this.metrics.consumer.byGroup[groupId] = { count: 0 };
    }
    this.metrics.consumer.byGroup[groupId].lag = lag;
    this.metrics.consumer.byGroup[groupId].lagUpdatedAt = Date.now();
  }

  // Calculate statistics
  getProducerStats() {
    const latencies = this.metrics.producer.produceLatencies;
    const uptime = Date.now() - this.metrics.system.startTime;

    return {
      totalMessages: this.metrics.producer.messagesProduced,
      totalBytes: this.metrics.producer.bytesProduced,
      errorCount: this.metrics.producer.errorCount,
      errorRate: this.metrics.producer.errorCount /
        (this.metrics.producer.messagesProduced + this.metrics.producer.errorCount) || 0,
      throughput: {
        messagesPerSecond: (this.metrics.producer.messagesProduced / uptime) * 1000,
        bytesPerSecond: (this.metrics.producer.bytesProduced / uptime) * 1000
      },
      latency: this._calculateLatencyStats(latencies),
      byTopic: this.metrics.producer.byTopic
    };
  }

  getConsumerStats() {
    const latencies = this.metrics.consumer.processLatencies;
    const uptime = Date.now() - this.metrics.system.startTime;

    return {
      totalMessages: this.metrics.consumer.messagesConsumed,
      totalBytes: this.metrics.consumer.bytesConsumed,
      errorCount: this.metrics.consumer.errorCount,
      errorRate: this.metrics.consumer.errorCount /
        (this.metrics.consumer.messagesConsumed + this.metrics.consumer.errorCount) || 0,
      throughput: {
        messagesPerSecond: (this.metrics.consumer.messagesConsumed / uptime) * 1000,
        bytesPerSecond: (this.metrics.consumer.bytesConsumed / uptime) * 1000
      },
      latency: this._calculateLatencyStats(latencies),
      byTopic: this.metrics.consumer.byTopic,
      byGroup: this.metrics.consumer.byGroup
    };
  }

  getLagStats() {
    const lagByGroup = {};

    for (const [groupId, data] of Object.entries(this.metrics.consumer.byGroup)) {
      if (data.lag !== undefined) {
        lagByGroup[groupId] = {
          lag: data.lag,
          lagUpdatedAt: data.lagUpdatedAt,
          ageMs: Date.now() - data.lagUpdatedAt
        };
      }
    }

    return lagByGroup;
  }

  _calculateLatencyStats(latencies) {
    if (latencies.length === 0) {
      return { min: 0, max: 0, avg: 0, p50: 0, p95: 0, p99: 0 };
    }

    const sorted = [...latencies].sort((a, b) => a - b);
    const sum = sorted.reduce((a, b) => a + b, 0);

    return {
      min: sorted[0],
      max: sorted[sorted.length - 1],
      avg: sum / sorted.length,
      p50: this._percentile(sorted, 50),
      p95: this._percentile(sorted, 95),
      p99: this._percentile(sorted, 99),
      count: sorted.length
    };
  }

  _percentile(sorted, p) {
    const index = Math.ceil((p / 100) * sorted.length) - 1;
    return sorted[Math.max(0, index)];
  }

  // Get summary report
  getSummary() {
    const uptime = Date.now() - this.metrics.system.startTime;

    return {
      uptime: {
        ms: uptime,
        formatted: this._formatDuration(uptime)
      },
      producer: this.getProducerStats(),
      consumer: this.getConsumerStats(),
      lag: this.getLagStats()
    };
  }

  _formatDuration(ms) {
    const seconds = Math.floor(ms / 1000);
    const minutes = Math.floor(seconds / 60);
    const hours = Math.floor(minutes / 60);

    if (hours > 0) {
      return `${hours}h ${minutes % 60}m ${seconds % 60}s`;
    } else if (minutes > 0) {
      return `${minutes}m ${seconds % 60}s`;
    } else {
      return `${seconds}s`;
    }
  }

  // Reset metrics
  reset() {
    this.metrics.producer.messagesProduced = 0;
    this.metrics.producer.bytesProduced = 0;
    this.metrics.producer.produceLatencies = [];
    this.metrics.producer.errorCount = 0;
    this.metrics.producer.byTopic = {};

    this.metrics.consumer.messagesConsumed = 0;
    this.metrics.consumer.bytesConsumed = 0;
    this.metrics.consumer.processLatencies = [];
    this.metrics.consumer.errorCount = 0;
    this.metrics.consumer.byTopic = {};
    this.metrics.consumer.byGroup = {};

    this.metrics.system.lastResetTime = Date.now();
  }

  // Export metrics in Prometheus format
  toPrometheusFormat() {
    const lines = [];
    const stats = this.getSummary();

    // Producer metrics
    lines.push(`# HELP kafka_producer_messages_total Total messages produced`);
    lines.push(`# TYPE kafka_producer_messages_total counter`);
    lines.push(`kafka_producer_messages_total ${stats.producer.totalMessages}`);

    lines.push(`# HELP kafka_producer_bytes_total Total bytes produced`);
    lines.push(`# TYPE kafka_producer_bytes_total counter`);
    lines.push(`kafka_producer_bytes_total ${stats.producer.totalBytes}`);

    lines.push(`# HELP kafka_producer_latency_ms Producer latency in milliseconds`);
    lines.push(`# TYPE kafka_producer_latency_ms summary`);
    lines.push(`kafka_producer_latency_ms{quantile="0.5"} ${stats.producer.latency.p50}`);
    lines.push(`kafka_producer_latency_ms{quantile="0.95"} ${stats.producer.latency.p95}`);
    lines.push(`kafka_producer_latency_ms{quantile="0.99"} ${stats.producer.latency.p99}`);

    // Consumer metrics
    lines.push(`# HELP kafka_consumer_messages_total Total messages consumed`);
    lines.push(`# TYPE kafka_consumer_messages_total counter`);
    lines.push(`kafka_consumer_messages_total ${stats.consumer.totalMessages}`);

    // Lag metrics
    for (const [groupId, lagData] of Object.entries(stats.lag)) {
      lines.push(`kafka_consumer_lag{group="${groupId}"} ${lagData.lag}`);
    }

    return lines.join('\n');
  }
}

module.exports = { MetricsCollector };
