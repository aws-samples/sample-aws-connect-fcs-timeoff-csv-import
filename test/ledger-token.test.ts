import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { DynamoDBDocumentClient, GetCommand, PutCommand } from '@aws-sdk/lib-dynamodb';
import { mockClient } from 'aws-sdk-client-mock';
import { beforeEach, describe, expect, it } from 'vitest';
import { baseToken, tokenForGeneration } from '../src/lib/client-token.js';
import { createDynamoLedger, planRow, type LedgerEntry } from '../src/lib/ledger.js';
import { forEachBounded } from '../src/lib/pool.js';

const body = { instanceId: 'i', userId: 'u', shiftActivityId: 'a', startAt: 1, endAt: 2, ruleFailureAction: 'REJECT' as const };
const entry = (status: string, generation = 1): LedgerEntry => ({ rowKey: 'k', generation, clientToken: 't', status, sourceKey: 'upload/x.csv', rowNumber: 1, updatedAt: '2026-12-16T00:00:00.000Z' });

describe('client token', () => {
  it('is deterministic, changes with any body field, and prefers the CSV token', () => {
    expect(baseToken(body)).toBe(baseToken({ ...body }));
    expect(baseToken(body)).not.toBe(baseToken({ ...body, endAt: 3 }));
    expect(baseToken(body)).not.toBe(baseToken({ ...body, description: 'x' }));
    expect(baseToken(body)).not.toBe(baseToken({ ...body, ruleFailureAction: 'OVERRIDE' }));
    expect(baseToken(body, 'hr-1')).toBe('hr-1');
  });

  it('derives a distinct, stable token per generation', () => {
    const base = baseToken(body);
    expect(tokenForGeneration(base, 1)).toBe(base);
    expect(tokenForGeneration(base, 2)).toBe(tokenForGeneration(base, 2));
    expect(tokenForGeneration(base, 2)).not.toBe(tokenForGeneration(base, 3));
    expect(tokenForGeneration(base, 2)).toHaveLength(64);
  });
});

describe('ledger plan', () => {
  it('skips approved rows, re-evaluates rejections, re-attaches everything else', () => {
    expect(planRow(undefined)).toEqual({ action: 'submit', generation: 1 });
    expect(planRow(entry('APPROVED'))).toMatchObject({ action: 'skip' });
    expect(planRow(entry('REJECTED', 2))).toEqual({ action: 'submit', generation: 3 });
    for (const status of ['PENDING', 'SUBMITTED', 'FAILED', 'CANCELLED']) expect(planRow(entry(status, 2))).toEqual({ action: 'submit', generation: 2 });
  });

  it('reads a known time off by id instead of creating it again', () => {
    for (const status of ['PENDING', 'SUBMITTED', 'CANCELLED']) {
      expect(planRow({ ...entry(status, 2), timeOffId: 'to-1' })).toMatchObject({ action: 'read', entry: { timeOffId: 'to-1', generation: 2 } });
    }
    // FAILED before an id came back: send the same token again.
    expect(planRow(entry('FAILED', 2))).toEqual({ action: 'submit', generation: 2 });
  });

  it('reports a reused client_token whose details changed, except after a rejection', () => {
    const was = (status: string) => ({ ...entry(status, 1), requestHash: 'old' });
    for (const status of ['APPROVED', 'PENDING', 'SUBMITTED', 'FAILED', 'CANCELLED']) expect(planRow(was(status), 'new')).toMatchObject({ action: 'conflict' });
    expect(planRow(was('REJECTED'), 'new')).toEqual({ action: 'submit', generation: 2 });
    expect(planRow(was('APPROVED'), 'old')).toMatchObject({ action: 'skip' });
    // Items written before requestHash existed are planned as before.
    expect(planRow(entry('APPROVED'), 'new')).toMatchObject({ action: 'skip' });
  });
});

describe('DynamoDB ledger', () => {
  const ddb = mockClient(DynamoDBDocumentClient);
  beforeEach(() => ddb.reset());

  it('reads consistently and writes an expiry', async () => {
    ddb.on(GetCommand).resolves({ Item: entry('APPROVED') });
    ddb.on(PutCommand).resolves({});
    const ledger = createDynamoLedger('ledger', 10, DynamoDBDocumentClient.from(new DynamoDBClient({ region: 'us-east-1', credentials: { accessKeyId: 'x', secretAccessKey: 'y' } })));
    expect(await ledger.get('k')).toMatchObject({ status: 'APPROVED' });
    expect(ddb.commandCalls(GetCommand)[0]!.args[0].input).toEqual({ TableName: 'ledger', Key: { rowKey: 'k' }, ConsistentRead: true });
    await ledger.put(entry('APPROVED'));
    expect(ddb.commandCalls(PutCommand)[0]!.args[0].input.Item).toMatchObject({ rowKey: 'k', expiresAt: Date.parse('2026-12-16T00:00:00Z') / 1000 + 10 * 86_400 });
  });
});

describe('bounded pool', () => {
  it('never runs more than the limit at once', async () => {
    let active = 0;
    let peak = 0;
    async function* items() {
      for (let i = 0; i < 50; i++) yield i;
    }
    await forEachBounded(items(), 3, async () => {
      active++;
      peak = Math.max(peak, active);
      await new Promise((r) => setTimeout(r, 1));
      active--;
    });
    expect(peak).toBe(3);
  });
});
