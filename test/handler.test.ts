/**
 * End to end through the Lambda handler with every AWS SDK client mocked: S3 event in,
 * GetObject streamed, Athena lookups, CreateTimeOff/GetTimeOff, output files PUT to S3.
 */
import { AthenaClient, GetQueryExecutionCommand, GetQueryResultsCommand, StartQueryExecutionCommand } from '@aws-sdk/client-athena';
import { ConnectSchedulingClient, CreateTimeOffCommand, GetTimeOffCommand } from '@aws-sdk/client-connectscheduling';
import { GetObjectCommand, PutObjectCommand, S3Client } from '@aws-sdk/client-s3';
import { sdkStreamMixin } from '@smithy/util-stream';
import type { Context, S3Event } from 'aws-lambda';
import { mockClient } from 'aws-sdk-client-mock';
import { Readable } from 'node:stream';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { decodeKey, handler, readSettings } from '../src/handlers/import-csv.js';
import { SHIFT_ACTIVITIES_QUERY, USERS_QUERY } from '../src/lib/athena-lookups.js';
import { HEADER, INSTANCE_ID, userArn, VACATION_ARN } from './fakes.js';

const s3 = mockClient(S3Client);
const athena = mockClient(AthenaClient);
const scheduling = mockClient(ConnectSchedulingClient);

const ENV = {
  INSTANCE_ID,
  IMPORT_BUCKET: 'import-bucket',
  BUCKET_OWNER_ACCOUNT_ID: '111122223333',
  ATHENA_WORKGROUP: 'timeoff-import',
  DATA_LAKE_DATABASE: 'connect_datalake',
  RULE_FAILURE_ACTION: 'REJECT',
  CONCURRENCY: '2',
};

const event = (key: string, bucket = 'import-bucket'): S3Event =>
  ({ Records: [{ s3: { bucket: { name: bucket }, object: { key } } }] }) as unknown as S3Event;
const context = { awsRequestId: 'req-1', getRemainingTimeInMillis: () => 900_000 } as unknown as Context;
const cells = (...values: string[]) => ({ Data: values.map((VarCharValue) => ({ VarCharValue })) });

function mockAthena() {
  athena.on(StartQueryExecutionCommand, { QueryString: USERS_QUERY }).resolves({ QueryExecutionId: 'q-users' });
  athena.on(StartQueryExecutionCommand, { QueryString: SHIFT_ACTIVITIES_QUERY }).resolves({ QueryExecutionId: 'q-acts' });
  athena.on(GetQueryExecutionCommand).resolves({ QueryExecution: { Status: { State: 'SUCCEEDED' } } });
  const users = ['user_id', 'user_arn', 'directory_user_id', 'agent_username'];
  athena.on(GetQueryResultsCommand, { QueryExecutionId: 'q-users' }).resolves({
    ResultSet: { ResultSetMetadata: { ColumnInfo: users.map((Name) => ({ Name, Type: 'varchar' })) }, Rows: [cells(...users), cells('user-001', userArn('user-001'), 'd1', 'agent001')] },
  });
  const acts = ['shift_activity_arn', 'shift_activity_name', 'shift_activity_version', 'type'];
  athena.on(GetQueryResultsCommand, { QueryExecutionId: 'q-acts' }).resolves({
    ResultSet: { ResultSetMetadata: { ColumnInfo: acts.map((Name) => ({ Name, Type: 'varchar' })) }, Rows: [cells(...acts), cells(VACATION_ARN, 'Vacation', '1', 'LEAVE')] },
  });
}

const written = () =>
  Object.fromEntries(s3.commandCalls(PutObjectCommand).map((c) => [c.args[0].input.Key!, c.args[0].input]));

async function bodyText(body: unknown): Promise<string> {
  if (typeof body === 'string') return body;
  if (body instanceof Uint8Array) return Buffer.from(body).toString('utf8');
  const chunks: Buffer[] = [];
  for await (const chunk of body as AsyncIterable<Buffer>) chunks.push(Buffer.from(chunk));
  return Buffer.concat(chunks).toString('utf8');
}

beforeEach(() => {
  s3.reset();
  athena.reset();
  scheduling.reset();
  vi.spyOn(process.stdout, 'write').mockImplementation(() => true);
  for (const [k, v] of Object.entries(ENV)) process.env[k] = v;
});
afterEach(() => {
  for (const k of [...Object.keys(ENV), 'POLL_DECISIONS', 'DECISION_READ_DELAY_SECONDS', 'LEDGER_TABLE', 'ALERT_TOPIC_ARN']) delete process.env[k];
});

describe('safety margin', () => {
  it('covers retries, the delayed read and the rate-limit queue', async () => {
    const { safetyMarginMs } = await import('../src/handlers/import-csv.js');
    const { readPolicy } = await import('../src/lib/scheduling-client.js');
    // 90 s retry budget + 90 s delay + 5 rows x 2 calls at 2/s (5 s) + 30 s.
    expect(safetyMarginMs({ concurrency: 5, apiRatePerSecond: 2, poll: readPolicy(90_000) })).toBe(215_000);
    // Reading off: retries + 5 creates at 2/s + 30 s.
    expect(safetyMarginMs({ concurrency: 5, apiRatePerSecond: 2, poll: null })).toBe(122_500);
  });
});

describe('import-csv handler', () => {
  it('streams the uploaded CSV, files time off and writes results, errors and summary to S3', async () => {
    const csv = `${HEADER}\nagent001,Vacation,2027-01-04T09:00:00Z,2027-01-04T17:00:00Z,Migrated,\nnobody,Vacation,2027-01-04T09:00:00Z,2027-01-04T17:00:00Z,,\n`;
    s3.on(GetObjectCommand).resolves({ Body: sdkStreamMixin(Readable.from([csv])) });
    s3.on(PutObjectCommand).resolves({});
    // Real timers here: read the decision at once instead of after 90 s.
    process.env.DECISION_READ_DELAY_SECONDS = '0';
    mockAthena();
    scheduling.on(CreateTimeOffCommand).resolves({ TimeOffId: 'to-1' });
    scheduling.on(GetTimeOffCommand).resolves({ TimeOffId: 'to-1', Status: 'APPROVED', ValidationResults: [] } as never);

    const [summary] = await handler(event('upload/wave+1/agents.csv'), context);

    expect(s3.commandCalls(GetObjectCommand)[0]!.args[0].input).toEqual({ Bucket: 'import-bucket', Key: 'upload/wave 1/agents.csv', ExpectedBucketOwner: '111122223333' });
    expect(summary).toMatchObject({ outcome: 'COMPLETED_WITH_ERRORS', counts: { rows: 2, approved: 1, failed: 1 } });
    const starts = athena.commandCalls(StartQueryExecutionCommand).map((c) => c.args[0].input);
    expect(starts).toHaveLength(2);
    // Both lookups are scoped to the configured instance by execution parameter, not SQL text.
    expect(starts.every((s) => s.QueryString?.includes('WHERE instance_id = ?'))).toBe(true);
    expect(starts.every((s) => JSON.stringify(s.ExecutionParameters) === JSON.stringify([`'${INSTANCE_ID}'`]))).toBe(true);
    expect(starts.every((s) => !s.QueryString?.includes(INSTANCE_ID))).toBe(true);
    expect(scheduling.commandCalls(CreateTimeOffCommand)[0]!.args[0].input).toMatchObject({ UserId: 'user-001', ShiftActivityId: VACATION_ARN, RuleFailureAction: 'REJECT' });

    const files = written();
    expect(Object.keys(files).sort()).toEqual(['errors/wave 1/agents.req-1.csv', 'results/wave 1/agents.req-1.csv', 'results/wave 1/agents.req-1.summary.json']);
    expect(Object.values(files).every((f) => f.ExpectedBucketOwner === '111122223333')).toBe(true);
    expect(await bodyText(files['errors/wave 1/agents.req-1.csv']!.Body)).toContain('UNKNOWN_USER');
    expect(await bodyText(files['results/wave 1/agents.req-1.csv']!.Body)).toContain('to-1,APPROVED');
  });

  it('ignores objects outside upload/*.csv and other buckets', async () => {
    expect(await handler(event('results/x.csv'), context)).toEqual([]);
    expect(await handler(event('upload/notes.txt'), context)).toEqual([]);
    expect(await handler(event('upload/x.csv', 'someone-elses-bucket'), context)).toEqual([]);
    expect(s3.commandCalls(GetObjectCommand)).toHaveLength(0);
  });

  it('refuses to start with invalid configuration', async () => {
    process.env.RULE_FAILURE_ACTION = 'WARN';
    await expect(handler(event('upload/x.csv'), context)).rejects.toThrow(/REJECT, OVERRIDE/);
    process.env.RULE_FAILURE_ACTION = 'REJECT';
    process.env.INSTANCE_ID = 'my-instance';
    await expect(handler(event('upload/x.csv'), context)).rejects.toThrow(/UUID/);
  });

  it('defaults to REJECT, concurrency 5 and polling on', () => {
    delete process.env.RULE_FAILURE_ACTION;
    delete process.env.CONCURRENCY;
    const { settings } = readSettings();
    expect(settings).toMatchObject({ ruleFailureAction: 'REJECT', concurrency: 5 });
    expect(settings.poll).toEqual({ delaysMs: [90_000], budgetMs: 90_000 });
  });

  it('reads DECISION_READ_DELAY_SECONDS', () => {
    process.env.DECISION_READ_DELAY_SECONDS = '45';
    try {
      expect(readSettings().settings.poll).toEqual({ delaysMs: [45_000], budgetMs: 45_000 });
    } finally {
      delete process.env.DECISION_READ_DELAY_SECONDS;
    }
  });

  it('decodes S3 event keys', () => {
    expect(decodeKey('upload/Wave+1%2Fa%C3%A9.csv')).toBe('upload/Wave 1/aé.csv');
  });
});
