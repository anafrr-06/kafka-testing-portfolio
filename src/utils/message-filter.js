/**
 * Message Filter
 *
 * Filters messages based on various criteria:
 * - Event type filtering
 * - Header-based filtering
 * - Content-based filtering
 * - Priority filtering
 */

class MessageFilter {
  constructor() {
    this.filters = [];
  }

  /**
   * Add event type filter
   */
  byEventType(...eventTypes) {
    this.filters.push({
      type: 'eventType',
      values: eventTypes,
      check: (message) => {
        try {
          const event = JSON.parse(message.value);
          return eventTypes.includes(event.eventType);
        } catch {
          return false;
        }
      }
    });
    return this;
  }

  /**
   * Add header filter
   */
  byHeader(headerName, ...allowedValues) {
    this.filters.push({
      type: 'header',
      header: headerName,
      values: allowedValues,
      check: (message) => {
        const headerValue = message.headers?.[headerName];
        return allowedValues.includes(headerValue);
      }
    });
    return this;
  }

  /**
   * Add key pattern filter
   */
  byKeyPattern(pattern) {
    const regex = new RegExp(pattern);
    this.filters.push({
      type: 'keyPattern',
      pattern,
      check: (message) => {
        return message.key && regex.test(message.key);
      }
    });
    return this;
  }

  /**
   * Add content filter (JSONPath-like)
   */
  byContent(path, ...allowedValues) {
    this.filters.push({
      type: 'content',
      path,
      values: allowedValues,
      check: (message) => {
        try {
          const event = JSON.parse(message.value);
          const value = this._getNestedValue(event, path);
          return allowedValues.includes(value);
        } catch {
          return false;
        }
      }
    });
    return this;
  }

  /**
   * Add numeric range filter
   */
  byRange(path, min, max) {
    this.filters.push({
      type: 'range',
      path,
      min,
      max,
      check: (message) => {
        try {
          const event = JSON.parse(message.value);
          const value = this._getNestedValue(event, path);
          return typeof value === 'number' && value >= min && value <= max;
        } catch {
          return false;
        }
      }
    });
    return this;
  }

  /**
   * Add time window filter
   */
  byTimeWindow(windowMinutes) {
    const cutoff = new Date(Date.now() - windowMinutes * 60 * 1000);
    this.filters.push({
      type: 'timeWindow',
      windowMinutes,
      check: (message) => {
        try {
          const event = JSON.parse(message.value);
          const timestamp = new Date(event.timestamp);
          return timestamp >= cutoff;
        } catch {
          return message.timestamp >= cutoff.getTime();
        }
      }
    });
    return this;
  }

  /**
   * Add custom filter function
   */
  custom(name, filterFn) {
    this.filters.push({
      type: 'custom',
      name,
      check: filterFn
    });
    return this;
  }

  /**
   * Apply all filters to messages
   */
  apply(messages) {
    if (this.filters.length === 0) {
      return messages;
    }

    return messages.filter(message => {
      return this.filters.every(filter => filter.check(message));
    });
  }

  /**
   * Apply filters with OR logic (match any)
   */
  applyAny(messages) {
    if (this.filters.length === 0) {
      return messages;
    }

    return messages.filter(message => {
      return this.filters.some(filter => filter.check(message));
    });
  }

  /**
   * Get filter summary
   */
  describe() {
    return this.filters.map(f => {
      switch (f.type) {
        case 'eventType':
          return `eventType in [${f.values.join(', ')}]`;
        case 'header':
          return `header[${f.header}] in [${f.values.join(', ')}]`;
        case 'keyPattern':
          return `key matches /${f.pattern}/`;
        case 'content':
          return `${f.path} in [${f.values.join(', ')}]`;
        case 'range':
          return `${f.path} between ${f.min} and ${f.max}`;
        case 'timeWindow':
          return `within last ${f.windowMinutes} minutes`;
        case 'custom':
          return `custom: ${f.name}`;
        default:
          return `unknown filter`;
      }
    });
  }

  /**
   * Get nested value from object by path
   */
  _getNestedValue(obj, path) {
    const parts = path.split('.');
    let current = obj;

    for (const part of parts) {
      if (current === null || current === undefined) {
        return undefined;
      }
      current = current[part];
    }

    return current;
  }

  /**
   * Reset all filters
   */
  reset() {
    this.filters = [];
    return this;
  }

  /**
   * Clone filter configuration
   */
  clone() {
    const newFilter = new MessageFilter();
    newFilter.filters = [...this.filters];
    return newFilter;
  }
}

module.exports = { MessageFilter };
