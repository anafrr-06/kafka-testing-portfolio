/**
 * Saga Pattern Tests
 *
 * Tests for distributed transaction coordination:
 * - Multi-step workflows
 * - Compensating transactions
 * - Failure handling
 * - Saga state management
 */

const { MockKafkaBroker } = require('../../src/mock-kafka-server');
const { SagaCoordinator } = require('../../src/consumers/saga-coordinator');

describe('Saga Coordinator Tests', () => {
  let broker;
  let coordinator;

  beforeEach(async () => {
    broker = new MockKafkaBroker();
    coordinator = new SagaCoordinator(broker);
    await coordinator.initialize();
  });

  afterEach(() => {
    broker.reset();
  });

  describe('Saga Lifecycle', () => {
    test('should start a new saga', () => {
      const saga = coordinator.startSaga('ORDER_PROCESSING', {
        orderId: 'ORD-001',
        customerId: 'CUST-001',
        amount: 100
      });

      expect(saga.sagaId).toBeDefined();
      expect(saga.type).toBe('ORDER_PROCESSING');
      expect(saga.status).toBe('STARTED');
      expect(saga.data.orderId).toBe('ORD-001');
    });

    test('should define saga steps', () => {
      const saga = coordinator.startSaga('ORDER_PROCESSING', { orderId: 'ORD-001' });

      coordinator.defineSteps(saga.sagaId, [
        {
          name: 'Reserve Inventory',
          command: 'RESERVE_INVENTORY',
          compensation: 'RELEASE_INVENTORY',
          payload: { productId: 'PROD-001', quantity: 2 }
        },
        {
          name: 'Process Payment',
          command: 'PROCESS_PAYMENT',
          compensation: 'REFUND_PAYMENT',
          payload: { amount: 100 }
        },
        {
          name: 'Create Shipment',
          command: 'CREATE_SHIPMENT',
          compensation: 'CANCEL_SHIPMENT'
        }
      ]);

      const updatedSaga = coordinator.getSaga(saga.sagaId);
      expect(updatedSaga.steps).toHaveLength(3);
      expect(updatedSaga.steps[0].status).toBe('PENDING');
    });

    test('should execute steps in order', () => {
      const saga = coordinator.startSaga('ORDER_PROCESSING', { orderId: 'ORD-001' });

      coordinator.defineSteps(saga.sagaId, [
        { name: 'Step 1', command: 'CMD_1', compensation: 'COMP_1' },
        { name: 'Step 2', command: 'CMD_2', compensation: 'COMP_2' }
      ]);

      // Execute first step
      const step1 = coordinator.executeNextStep(saga.sagaId);
      expect(step1.name).toBe('Step 1');
      expect(step1.status).toBe('EXECUTING');

      // Complete first step
      coordinator.completeStep(saga.sagaId, 0, { success: true });

      const updatedSaga = coordinator.getSaga(saga.sagaId);
      expect(updatedSaga.steps[0].status).toBe('COMPLETED');
      expect(updatedSaga.currentStep).toBe(1);
    });

    test('should complete saga when all steps done', () => {
      const saga = coordinator.startSaga('SIMPLE_SAGA', {});

      coordinator.defineSteps(saga.sagaId, [
        { name: 'Only Step', command: 'CMD', compensation: 'COMP' }
      ]);

      coordinator.executeNextStep(saga.sagaId);
      coordinator.completeStep(saga.sagaId, 0, { done: true });

      // Execute next (should complete saga)
      const result = coordinator.executeNextStep(saga.sagaId);

      expect(result.status).toBe('COMPLETED');
      expect(result.completedAt).toBeDefined();
    });
  });

  describe('Compensation Handling', () => {
    test('should start compensation on step failure', () => {
      const saga = coordinator.startSaga('ORDER_PROCESSING', {});

      coordinator.defineSteps(saga.sagaId, [
        { name: 'Step 1', command: 'CMD_1', compensation: 'COMP_1' },
        { name: 'Step 2', command: 'CMD_2', compensation: 'COMP_2' },
        { name: 'Step 3', command: 'CMD_3', compensation: 'COMP_3' }
      ]);

      // Complete first two steps
      coordinator.executeNextStep(saga.sagaId);
      coordinator.completeStep(saga.sagaId, 0, { result: 'ok' });

      coordinator.executeNextStep(saga.sagaId);
      coordinator.completeStep(saga.sagaId, 1, { result: 'ok' });

      // Fail third step
      coordinator.executeNextStep(saga.sagaId);
      const failedSaga = coordinator.failStep(saga.sagaId, 2, 'Payment failed');

      expect(failedSaga.status).toBe('COMPENSATING');
      expect(failedSaga.compensatingSteps).toHaveLength(2); // Steps 0 and 1 need compensation
    });

    test('should execute compensations in reverse order', () => {
      const saga = coordinator.startSaga('ORDER_PROCESSING', {});

      coordinator.defineSteps(saga.sagaId, [
        { name: 'Step 1', command: 'CMD_1', compensation: 'COMP_1' },
        { name: 'Step 2', command: 'CMD_2', compensation: 'COMP_2' },
        { name: 'Step 3', command: 'CMD_3', compensation: 'COMP_3' }
      ]);

      // Complete steps 0 and 1
      coordinator.executeNextStep(saga.sagaId);
      coordinator.completeStep(saga.sagaId, 0, {});
      coordinator.executeNextStep(saga.sagaId);
      coordinator.completeStep(saga.sagaId, 1, {});

      // Fail on step 2 (step 2 itself won't be compensated, only 0 and 1)
      coordinator.executeNextStep(saga.sagaId);
      coordinator.failStep(saga.sagaId, 2, 'Step 3 failed');

      // First compensation should be for Step 2 (index 1, last completed)
      const comp1 = coordinator.executeNextCompensation(saga.sagaId);
      expect(comp1.originalStep).toBe(1);
      expect(comp1.compensation).toBe('COMP_2');

      coordinator.completeCompensation(saga.sagaId, 1);

      // Second compensation should be for Step 1 (index 0)
      const comp2 = coordinator.executeNextCompensation(saga.sagaId);
      expect(comp2.originalStep).toBe(0);
      expect(comp2.compensation).toBe('COMP_1');
    });

    test('should mark saga as failed after all compensations', () => {
      const saga = coordinator.startSaga('ORDER_PROCESSING', {});

      coordinator.defineSteps(saga.sagaId, [
        { name: 'Step 1', command: 'CMD_1', compensation: 'COMP_1' }
      ]);

      coordinator.executeNextStep(saga.sagaId);
      coordinator.completeStep(saga.sagaId, 0, {});

      // Fail
      coordinator.failStep(saga.sagaId, 0, 'Error');

      // Execute compensation
      coordinator.executeNextCompensation(saga.sagaId);
      coordinator.completeCompensation(saga.sagaId, 0);

      // No more compensations - should fail saga
      const result = coordinator.executeNextCompensation(saga.sagaId);
      expect(result.status).toBe('FAILED');
    });
  });

  describe('Saga Events', () => {
    test('should emit saga started event', () => {
      coordinator.startSaga('ORDER_PROCESSING', { orderId: 'ORD-001' });

      broker.createConsumerGroup('test');
      broker.subscribe('test', 'saga-events');
      const messages = broker.consume('test', 'saga-events');

      expect(messages.length).toBeGreaterThan(0);
      const event = JSON.parse(messages[0].value);
      expect(event.eventType).toBe('SAGA_STARTED');
    });

    test('should emit step completed events', () => {
      const saga = coordinator.startSaga('ORDER_PROCESSING', {});
      coordinator.defineSteps(saga.sagaId, [
        { name: 'Step 1', command: 'CMD_1', compensation: 'COMP_1' }
      ]);

      coordinator.executeNextStep(saga.sagaId);
      coordinator.completeStep(saga.sagaId, 0, { result: 'success' });

      broker.createConsumerGroup('test');
      broker.subscribe('test', 'saga-events');
      const messages = broker.consume('test', 'saga-events', { maxMessages: 10 });

      const events = messages.map(m => JSON.parse(m.value).eventType);
      expect(events).toContain('SAGA_STEP_COMPLETED');
    });

    test('should emit commands to command topic', () => {
      const saga = coordinator.startSaga('ORDER_PROCESSING', { amount: 100 });
      coordinator.defineSteps(saga.sagaId, [
        { name: 'Process Payment', command: 'PROCESS_PAYMENT', payload: { method: 'card' } }
      ]);

      coordinator.executeNextStep(saga.sagaId);

      broker.createConsumerGroup('cmd-test');
      broker.subscribe('cmd-test', 'saga-commands');
      const messages = broker.consume('cmd-test', 'saga-commands');

      expect(messages.length).toBeGreaterThan(0);
      const command = JSON.parse(messages[0].value);
      expect(command.commandType).toBe('PROCESS_PAYMENT');
      expect(command.data.amount).toBe(100);
      expect(command.data.method).toBe('card');
    });
  });

  describe('Active Saga Management', () => {
    test('should track active sagas', () => {
      coordinator.startSaga('SAGA_1', {});
      coordinator.startSaga('SAGA_2', {});

      const active = coordinator.getActiveSagas();
      expect(active).toHaveLength(2);
    });

    test('should not include completed sagas in active list', () => {
      const saga = coordinator.startSaga('SIMPLE', {});
      coordinator.defineSteps(saga.sagaId, [
        { name: 'Step', command: 'CMD' }
      ]);

      coordinator.executeNextStep(saga.sagaId);
      coordinator.completeStep(saga.sagaId, 0, {});
      coordinator.executeNextStep(saga.sagaId); // Completes saga

      const active = coordinator.getActiveSagas();
      expect(active).toHaveLength(0);
    });
  });
});
