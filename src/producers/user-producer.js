/**
 * User Event Producer
 *
 * Produces user-related events demonstrating:
 * - User lifecycle events
 * - Activity tracking
 * - Audit logging
 * - GDPR compliance events
 */

const { v4: uuidv4 } = require('uuid');

class UserProducer {
  constructor(broker) {
    this.broker = broker;
    this.topic = 'users';
    this.activityTopic = 'user-activity';
    this.auditTopic = 'audit-log';
  }

  async initialize() {
    try {
      this.broker.createTopic(this.topic, 3);
    } catch (e) { /* exists */ }

    try {
      this.broker.createTopic(this.activityTopic, 6);
    } catch (e) { /* exists */ }

    try {
      this.broker.createTopic(this.auditTopic, 2);
    } catch (e) { /* exists */ }
  }

  /**
   * User registered event
   */
  produceUserRegistered(user) {
    const event = {
      eventType: 'USER_REGISTERED',
      eventId: uuidv4(),
      timestamp: new Date().toISOString(),
      data: {
        userId: user.userId || uuidv4(),
        email: user.email,
        username: user.username,
        registrationSource: user.source || 'web',
        marketingConsent: user.marketingConsent || false,
        createdAt: new Date().toISOString()
      }
    };

    this._logAudit('USER_REGISTERED', event.data.userId, { email: user.email });

    return this.broker.produce(this.topic, {
      key: event.data.userId,
      value: JSON.stringify(event),
      headers: { 'event-type': 'USER_REGISTERED' }
    });
  }

  /**
   * User profile updated event
   */
  produceProfileUpdated(userId, changes) {
    const event = {
      eventType: 'PROFILE_UPDATED',
      eventId: uuidv4(),
      timestamp: new Date().toISOString(),
      data: {
        userId,
        changes,
        updatedFields: Object.keys(changes),
        updatedAt: new Date().toISOString()
      }
    };

    this._logAudit('PROFILE_UPDATED', userId, { fields: Object.keys(changes) });

    return this.broker.produce(this.topic, {
      key: userId,
      value: JSON.stringify(event),
      headers: { 'event-type': 'PROFILE_UPDATED' }
    });
  }

  /**
   * User login event
   */
  produceUserLogin(userId, metadata) {
    const event = {
      eventType: 'USER_LOGIN',
      eventId: uuidv4(),
      timestamp: new Date().toISOString(),
      data: {
        userId,
        ipAddress: metadata.ipAddress,
        userAgent: metadata.userAgent,
        deviceType: metadata.deviceType,
        location: metadata.location,
        loginAt: new Date().toISOString()
      }
    };

    return this.broker.produce(this.activityTopic, {
      key: userId,
      value: JSON.stringify(event),
      headers: { 'event-type': 'USER_LOGIN' }
    });
  }

  /**
   * User logout event
   */
  produceUserLogout(userId, sessionDuration) {
    const event = {
      eventType: 'USER_LOGOUT',
      eventId: uuidv4(),
      timestamp: new Date().toISOString(),
      data: {
        userId,
        sessionDurationMs: sessionDuration,
        logoutAt: new Date().toISOString()
      }
    };

    return this.broker.produce(this.activityTopic, {
      key: userId,
      value: JSON.stringify(event),
      headers: { 'event-type': 'USER_LOGOUT' }
    });
  }

  /**
   * User password changed event
   */
  producePasswordChanged(userId, reason) {
    const event = {
      eventType: 'PASSWORD_CHANGED',
      eventId: uuidv4(),
      timestamp: new Date().toISOString(),
      data: {
        userId,
        reason, // 'user_initiated', 'reset', 'admin_reset'
        changedAt: new Date().toISOString()
      }
    };

    this._logAudit('PASSWORD_CHANGED', userId, { reason });

    return this.broker.produce(this.topic, {
      key: userId,
      value: JSON.stringify(event),
      headers: {
        'event-type': 'PASSWORD_CHANGED',
        'security-event': 'true'
      }
    });
  }

  /**
   * User deactivated event
   */
  produceUserDeactivated(userId, reason, deactivatedBy) {
    const event = {
      eventType: 'USER_DEACTIVATED',
      eventId: uuidv4(),
      timestamp: new Date().toISOString(),
      data: {
        userId,
        reason,
        deactivatedBy,
        deactivatedAt: new Date().toISOString()
      }
    };

    this._logAudit('USER_DEACTIVATED', userId, { reason, deactivatedBy });

    return this.broker.produce(this.topic, {
      key: userId,
      value: JSON.stringify(event),
      headers: { 'event-type': 'USER_DEACTIVATED' }
    });
  }

  /**
   * GDPR Data export requested
   */
  produceDataExportRequested(userId) {
    const event = {
      eventType: 'DATA_EXPORT_REQUESTED',
      eventId: uuidv4(),
      timestamp: new Date().toISOString(),
      data: {
        userId,
        requestId: uuidv4(),
        requestedAt: new Date().toISOString(),
        estimatedCompletionAt: new Date(Date.now() + 24 * 60 * 60 * 1000).toISOString()
      }
    };

    this._logAudit('DATA_EXPORT_REQUESTED', userId, { requestId: event.data.requestId });

    return this.broker.produce(this.topic, {
      key: userId,
      value: JSON.stringify(event),
      headers: {
        'event-type': 'DATA_EXPORT_REQUESTED',
        'gdpr-request': 'true'
      }
    });
  }

  /**
   * GDPR Data deletion requested
   */
  produceDataDeletionRequested(userId) {
    const event = {
      eventType: 'DATA_DELETION_REQUESTED',
      eventId: uuidv4(),
      timestamp: new Date().toISOString(),
      data: {
        userId,
        requestId: uuidv4(),
        requestedAt: new Date().toISOString(),
        scheduledDeletionAt: new Date(Date.now() + 30 * 24 * 60 * 60 * 1000).toISOString()
      }
    };

    this._logAudit('DATA_DELETION_REQUESTED', userId, { requestId: event.data.requestId });

    return this.broker.produce(this.topic, {
      key: userId,
      value: JSON.stringify(event),
      headers: {
        'event-type': 'DATA_DELETION_REQUESTED',
        'gdpr-request': 'true'
      }
    });
  }

  /**
   * Internal audit logging
   */
  _logAudit(action, userId, details) {
    const auditEvent = {
      eventType: 'AUDIT_LOG',
      eventId: uuidv4(),
      timestamp: new Date().toISOString(),
      data: {
        action,
        userId,
        details,
        loggedAt: new Date().toISOString()
      }
    };

    try {
      this.broker.produce(this.auditTopic, {
        key: userId,
        value: JSON.stringify(auditEvent),
        headers: { 'event-type': 'AUDIT_LOG' }
      });
    } catch (e) {
      // Audit topic might not exist in tests
    }
  }
}

module.exports = { UserProducer };
