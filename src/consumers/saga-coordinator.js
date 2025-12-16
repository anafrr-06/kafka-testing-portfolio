/**
 * Saga Coordinator
 *
 * Coordinates distributed transactions using the Saga pattern:
 * - Orchestrates multi-step workflows
 * - Handles compensating transactions
 * - Tracks saga state
 * - Manages timeouts and retries
 */

const { v4: uuidv4 } = require('uuid');

class SagaCoordinator {
  constructor(broker) {
    this.broker = broker;
    this.sagas = new Map();
    this.sagaTopic = 'saga-events';
    this.commandTopic = 'saga-commands';
  }

  async initialize() {
    try {
      this.broker.createTopic(this.sagaTopic, 3);
    } catch (e) { /* exists */ }

    try {
      this.broker.createTopic(this.commandTopic, 3);
    } catch (e) { /* exists */ }
  }

  /**
   * Start a new saga
   */
  startSaga(sagaType, data) {
    const sagaId = uuidv4();
    const saga = {
      sagaId,
      type: sagaType,
      data,
      steps: [],
      currentStep: 0,
      status: 'STARTED',
      compensatingSteps: [],
      startedAt: new Date().toISOString(),
      lastUpdatedAt: new Date().toISOString()
    };

    this.sagas.set(sagaId, saga);

    this.broker.produce(this.sagaTopic, {
      key: sagaId,
      value: JSON.stringify({
        eventType: 'SAGA_STARTED',
        sagaId,
        sagaType,
        data,
        timestamp: new Date().toISOString()
      }),
      headers: { 'event-type': 'SAGA_STARTED' }
    });

    return saga;
  }

  /**
   * Define saga steps
   */
  defineSteps(sagaId, steps) {
    const saga = this.sagas.get(sagaId);
    if (!saga) throw new Error(`Saga ${sagaId} not found`);

    saga.steps = steps.map((step, index) => ({
      ...step,
      index,
      status: 'PENDING',
      startedAt: null,
      completedAt: null
    }));

    this.sagas.set(sagaId, saga);
    return saga;
  }

  /**
   * Execute next step
   */
  executeNextStep(sagaId) {
    const saga = this.sagas.get(sagaId);
    if (!saga) throw new Error(`Saga ${sagaId} not found`);

    if (saga.currentStep >= saga.steps.length) {
      return this._completeSaga(sagaId);
    }

    const step = saga.steps[saga.currentStep];
    step.status = 'EXECUTING';
    step.startedAt = new Date().toISOString();

    // Emit command for step
    this.broker.produce(this.commandTopic, {
      key: sagaId,
      value: JSON.stringify({
        commandType: step.command,
        sagaId,
        stepIndex: saga.currentStep,
        data: { ...saga.data, ...step.payload },
        timestamp: new Date().toISOString()
      }),
      headers: {
        'command-type': step.command,
        'saga-id': sagaId
      }
    });

    saga.lastUpdatedAt = new Date().toISOString();
    this.sagas.set(sagaId, saga);

    return step;
  }

  /**
   * Mark step as completed
   */
  completeStep(sagaId, stepIndex, result) {
    const saga = this.sagas.get(sagaId);
    if (!saga) throw new Error(`Saga ${sagaId} not found`);

    const step = saga.steps[stepIndex];
    if (!step) throw new Error(`Step ${stepIndex} not found`);

    step.status = 'COMPLETED';
    step.completedAt = new Date().toISOString();
    step.result = result;

    saga.currentStep++;
    saga.lastUpdatedAt = new Date().toISOString();

    this.broker.produce(this.sagaTopic, {
      key: sagaId,
      value: JSON.stringify({
        eventType: 'SAGA_STEP_COMPLETED',
        sagaId,
        stepIndex,
        stepName: step.name,
        result,
        timestamp: new Date().toISOString()
      }),
      headers: { 'event-type': 'SAGA_STEP_COMPLETED' }
    });

    this.sagas.set(sagaId, saga);
    return saga;
  }

  /**
   * Handle step failure
   */
  failStep(sagaId, stepIndex, error) {
    const saga = this.sagas.get(sagaId);
    if (!saga) throw new Error(`Saga ${sagaId} not found`);

    const step = saga.steps[stepIndex];
    step.status = 'FAILED';
    step.error = error;
    step.failedAt = new Date().toISOString();

    saga.status = 'COMPENSATING';

    this.broker.produce(this.sagaTopic, {
      key: sagaId,
      value: JSON.stringify({
        eventType: 'SAGA_STEP_FAILED',
        sagaId,
        stepIndex,
        stepName: step.name,
        error,
        timestamp: new Date().toISOString()
      }),
      headers: { 'event-type': 'SAGA_STEP_FAILED' }
    });

    this.sagas.set(sagaId, saga);
    return this._startCompensation(sagaId);
  }

  /**
   * Start compensation for failed saga
   */
  _startCompensation(sagaId) {
    const saga = this.sagas.get(sagaId);

    // Get completed steps that need compensation (in reverse order)
    const stepsToCompensate = saga.steps
      .filter(s => s.status === 'COMPLETED' && s.compensation)
      .reverse();

    saga.compensatingSteps = stepsToCompensate.map(s => ({
      originalStep: s.index,
      compensation: s.compensation,
      status: 'PENDING'
    }));

    this.broker.produce(this.sagaTopic, {
      key: sagaId,
      value: JSON.stringify({
        eventType: 'SAGA_COMPENSATION_STARTED',
        sagaId,
        stepsToCompensate: stepsToCompensate.length,
        timestamp: new Date().toISOString()
      }),
      headers: { 'event-type': 'SAGA_COMPENSATION_STARTED' }
    });

    this.sagas.set(sagaId, saga);
    return saga;
  }

  /**
   * Execute next compensation step
   */
  executeNextCompensation(sagaId) {
    const saga = this.sagas.get(sagaId);
    if (!saga) throw new Error(`Saga ${sagaId} not found`);

    const pendingComp = saga.compensatingSteps.find(c => c.status === 'PENDING');
    if (!pendingComp) {
      return this._failSaga(sagaId);
    }

    pendingComp.status = 'EXECUTING';

    this.broker.produce(this.commandTopic, {
      key: sagaId,
      value: JSON.stringify({
        commandType: pendingComp.compensation,
        sagaId,
        isCompensation: true,
        originalStepIndex: pendingComp.originalStep,
        timestamp: new Date().toISOString()
      }),
      headers: {
        'command-type': pendingComp.compensation,
        'compensation': 'true'
      }
    });

    this.sagas.set(sagaId, saga);
    return pendingComp;
  }

  /**
   * Complete compensation step
   */
  completeCompensation(sagaId, originalStepIndex) {
    const saga = this.sagas.get(sagaId);
    const comp = saga.compensatingSteps.find(c => c.originalStep === originalStepIndex);

    if (comp) {
      comp.status = 'COMPLETED';
      comp.completedAt = new Date().toISOString();
    }

    this.sagas.set(sagaId, saga);
    return saga;
  }

  _completeSaga(sagaId) {
    const saga = this.sagas.get(sagaId);
    saga.status = 'COMPLETED';
    saga.completedAt = new Date().toISOString();

    this.broker.produce(this.sagaTopic, {
      key: sagaId,
      value: JSON.stringify({
        eventType: 'SAGA_COMPLETED',
        sagaId,
        duration: new Date() - new Date(saga.startedAt),
        timestamp: new Date().toISOString()
      }),
      headers: { 'event-type': 'SAGA_COMPLETED' }
    });

    this.sagas.set(sagaId, saga);
    return saga;
  }

  _failSaga(sagaId) {
    const saga = this.sagas.get(sagaId);
    saga.status = 'FAILED';
    saga.failedAt = new Date().toISOString();

    this.broker.produce(this.sagaTopic, {
      key: sagaId,
      value: JSON.stringify({
        eventType: 'SAGA_FAILED',
        sagaId,
        timestamp: new Date().toISOString()
      }),
      headers: { 'event-type': 'SAGA_FAILED' }
    });

    this.sagas.set(sagaId, saga);
    return saga;
  }

  getSaga(sagaId) {
    return this.sagas.get(sagaId);
  }

  getActiveSagas() {
    return Array.from(this.sagas.values())
      .filter(s => !['COMPLETED', 'FAILED'].includes(s.status));
  }
}

module.exports = { SagaCoordinator };
