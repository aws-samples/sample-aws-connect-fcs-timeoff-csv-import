import { ConnectSchedulingClient, CreateTimeOffCommand, GetTimeOffCommand } from '@aws-sdk/client-connectscheduling';
import { mockClient } from 'aws-sdk-client-mock';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { createSchedulingApi, describeApiError, fileAndAwaitDecision, type CreateTimeOffInput } from '../src/lib/scheduling-client.js';
import { fakeTiming, serviceError } from './fakes.js';

const scheduling = mockClient(ConnectSchedulingClient);
const input: CreateTimeOffInput = {
  instanceId: '11111111-2222-3333-4444-555555555555',
  userId: 'user-1',
  shiftActivityId: 'arn:aws:connect:us-east-1:111122223333:instance/x/shift-activity/vacation',
  startAt: Date.parse('2027-01-04T09:00:00Z'),
  endAt: Date.parse('2027-01-04T17:00:00Z'),
  clientToken: 'a'.repeat(64),
  description: 'Migrated from legacy WFM',
  ruleFailureAction: 'REJECT',
};
const api = () => createSchedulingApi(new ConnectSchedulingClient({ region: 'us-east-1', credentials: { accessKeyId: 'x', secretAccessKey: 'y' } }));

beforeEach(() => {
  scheduling.reset();
  vi.spyOn(process.stdout, 'write').mockImplementation(() => true);
});

describe('scheduling client', () => {
  it('sends AUTOMATIC with REJECT by default, the ClientToken, and Date timestamps', async () => {
    scheduling.on(CreateTimeOffCommand).resolves({ TimeOffId: 'to-1' });
    scheduling.on(GetTimeOffCommand).resolves({ TimeOffId: 'to-1', Status: 'APPROVED' } as never);

    await fileAndAwaitDecision(api(), input, { deps: fakeTiming() });

    expect(scheduling.commandCalls(CreateTimeOffCommand)[0]!.args[0].input).toEqual({
      InstanceId: input.instanceId,
      UserId: 'user-1',
      ShiftActivityId: input.shiftActivityId,
      StartAt: new Date(input.startAt),
      EndAt: new Date(input.endAt),
      ApprovalType: 'AUTOMATIC',
      RuleFailureAction: 'REJECT',
      ClientToken: input.clientToken,
      Description: 'Migrated from legacy WFM',
    });
    expect(JSON.stringify(scheduling.calls().map((c) => c.args[0].input))).not.toContain('OVERRIDE');
  });

  it('sends OVERRIDE only when configured, and omits an empty Description', async () => {
    scheduling.on(CreateTimeOffCommand).resolves({ TimeOffId: 'to-1' });
    const { description: _omit, ...noDescription } = input;
    await fileAndAwaitDecision(api(), { ...noDescription, ruleFailureAction: 'OVERRIDE' }, { poll: null, deps: fakeTiming() });
    const sent = scheduling.commandCalls(CreateTimeOffCommand)[0]!.args[0].input;
    expect(sent.RuleFailureAction).toBe('OVERRIDE');
    expect(sent).not.toHaveProperty('Description');
  });

  it('reads the decision back with GetTimeOff after PENDING, with bounded waits', async () => {
    scheduling.on(CreateTimeOffCommand).resolves({ TimeOffId: 'to-1' });
    scheduling
      .on(GetTimeOffCommand)
      .resolvesOnce({ Status: 'PENDING' } as never)
      .resolves({ Status: 'REJECTED', ValidationResults: [{ Code: 'CONFLICTING_TIME_OFF_REQUEST', Severity: 'ERROR' }] } as never);
    const timing = fakeTiming();

    const decision = await fileAndAwaitDecision(api(), input, { deps: timing, poll: { delaysMs: [90_000, 30_000], budgetMs: 120_000 } });

    expect(decision).toEqual({ timeOffId: 'to-1', status: 'REJECTED', validationResults: [{ code: 'CONFLICTING_TIME_OFF_REQUEST', severity: 'ERROR' }] });
    expect(scheduling.commandCalls(GetTimeOffCommand)[0]!.args[0].input).toEqual({ InstanceId: input.instanceId, UserId: 'user-1', TimeOffId: 'to-1' });
    // First read 90 s after the create (PENDING), the second 30 s later (decided).
    expect(timing.sleeps).toEqual([90_000, 30_000]);
  });

  it('reports a created time off as SUBMITTED with its id when GetTimeOff keeps failing', async () => {
    scheduling.on(CreateTimeOffCommand).resolves({ TimeOffId: 'to-1' });
    scheduling.on(GetTimeOffCommand).rejects(serviceError('ThrottlingException', { RetryAfterSeconds: 1 }));
    const decision = await fileAndAwaitDecision(api(), input, { deps: fakeTiming(), retry: { maxAttempts: 2, baseDelayMs: 100, maxDelayMs: 1_000, budgetMs: 5_000 } });
    expect(decision).toEqual({ timeOffId: 'to-1', status: 'SUBMITTED', validationResults: [], readError: 'ThrottlingException' });
  });

  it('a failed CreateTimeOff still throws', async () => {
    scheduling.on(CreateTimeOffCommand).rejects(serviceError('ValidationException'));
    await expect(fileAndAwaitDecision(api(), input, { deps: fakeTiming() })).rejects.toThrow();
  });

  it('reads once by default, 90 s after the create', async () => {
    scheduling.on(CreateTimeOffCommand).resolves({ TimeOffId: 'to-1' });
    scheduling.on(GetTimeOffCommand).resolves({ Status: 'PENDING' } as never);
    const timing = fakeTiming();
    const decision = await fileAndAwaitDecision(api(), input, { deps: timing });
    expect(decision.status).toBe('PENDING');
    expect(scheduling.commandCalls(GetTimeOffCommand)).toHaveLength(1);
    expect(timing.sleeps).toEqual([90_000]);
  });

  it('starts no read after the deadline and reports the time off SUBMITTED with its id', async () => {
    scheduling.on(CreateTimeOffCommand).resolves({ TimeOffId: 'to-1' });
    scheduling.on(GetTimeOffCommand).resolves({ Status: 'APPROVED' } as never);
    const timing = fakeTiming();
    const decision = await fileAndAwaitDecision(api(), input, { deps: timing, deadline: timing.now() - 1 });
    expect(decision).toEqual({ timeOffId: 'to-1', status: 'SUBMITTED', validationResults: [], readError: 'LambdaTimeBudget' });
    expect(scheduling.commandCalls(GetTimeOffCommand)).toHaveLength(0);
  });

  it('gives up polling at the budget and reports PENDING', async () => {
    scheduling.on(CreateTimeOffCommand).resolves({ TimeOffId: 'to-1' });
    scheduling.on(GetTimeOffCommand).resolves({ Status: 'PENDING' } as never);
    const timing = fakeTiming();
    const decision = await fileAndAwaitDecision(api(), input, { deps: timing, poll: { delaysMs: [1_000, 1_000, 1_000], budgetMs: 2_500 } });
    expect(decision.status).toBe('PENDING');
    expect(timing.sleeps).toEqual([1_000, 1_000]);
  });

  it('retries CreateTimeOff on throttling with the same ClientToken', async () => {
    scheduling
      .on(CreateTimeOffCommand)
      .rejectsOnce(serviceError('ThrottlingException', { RetryAfterSeconds: 1 }))
      .resolves({ TimeOffId: 'to-1' });
    await fileAndAwaitDecision(api(), input, { poll: null, deps: fakeTiming() });
    const tokens = scheduling.commandCalls(CreateTimeOffCommand).map((c) => c.args[0].input.ClientToken);
    expect(tokens).toEqual([input.clientToken, input.clientToken]);
  });

  it('fails clearly when CreateTimeOff returns no TimeOffId', async () => {
    scheduling.on(CreateTimeOffCommand).resolves({});
    await expect(fileAndAwaitDecision(api(), input, { poll: null, deps: fakeTiming() })).rejects.toThrow('no TimeOffId');
  });

  it('describes API errors by name, Reason and fields', () => {
    expect(describeApiError(serviceError('ValidationException', { Reason: 'FIELD_VALIDATION_FAILED', FieldList: [{ Name: 'UserId' }] }))).toEqual({
      code: 'ValidationException',
      reason: 'FIELD_VALIDATION_FAILED fields=UserId',
    });
    expect(describeApiError(serviceError('ConflictException'))).toEqual({ code: 'ConflictException', reason: 'ConflictException from fake' });
  });
});
