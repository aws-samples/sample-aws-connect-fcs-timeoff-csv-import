import { AthenaClient, GetQueryExecutionCommand, GetQueryResultsCommand, StartQueryExecutionCommand } from '@aws-sdk/client-athena';
import { mockClient } from 'aws-sdk-client-mock';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { buildLookups, createAthenaRunner, instanceOfArn, SHIFT_ACTIVITIES_QUERY, USERS_QUERY } from '../src/lib/athena-lookups.js';
import { FakeAthena, fakeTiming, INSTANCE_ID, SICK_ARN, VACATION_ARN } from './fakes.js';

const athena = mockClient(AthenaClient);
const settings = { workGroup: 'timeoff-import', database: 'connect_datalake', catalog: 'AwsDataCatalog' };
const client = () => new AthenaClient({ region: 'us-east-1', credentials: { accessKeyId: 'x', secretAccessKey: 'y' } });
const cells = (...values: string[]) => ({ Data: values.map((VarCharValue) => ({ VarCharValue })) });

beforeEach(() => {
  athena.reset();
  vi.spyOn(process.stdout, 'write').mockImplementation(() => true);
});

describe('Athena runner', () => {
  it('runs the query in the workgroup and database, waits, and pages through results', async () => {
    athena.on(StartQueryExecutionCommand).resolves({ QueryExecutionId: 'q-1' });
    athena
      .on(GetQueryExecutionCommand)
      .resolvesOnce({ QueryExecution: { Status: { State: 'RUNNING' } } })
      .resolves({ QueryExecution: { Status: { State: 'SUCCEEDED' } } });
    const meta = { ColumnInfo: [{ Name: 'user_id', Type: 'varchar' }, { Name: 'agent_username', Type: 'varchar' }] };
    athena
      .on(GetQueryResultsCommand, { QueryExecutionId: 'q-1', NextToken: undefined })
      .resolves({ ResultSet: { ResultSetMetadata: meta, Rows: [cells('user_id', 'agent_username'), cells('u1', 'alice')] }, NextToken: 'page-2' })
      .on(GetQueryResultsCommand, { QueryExecutionId: 'q-1', NextToken: 'page-2' })
      .resolves({ ResultSet: { ResultSetMetadata: meta, Rows: [cells('u2', 'bob')] } });
    const timing = fakeTiming(0);

    const rows = await createAthenaRunner(settings, client(), timing).run(USERS_QUERY, [`'${INSTANCE_ID}'`]);

    expect(rows).toEqual([{ user_id: 'u1', agent_username: 'alice' }, { user_id: 'u2', agent_username: 'bob' }]);
    expect(athena.commandCalls(StartQueryExecutionCommand)[0]!.args[0].input).toEqual({
      QueryString: USERS_QUERY,
      ExecutionParameters: [`'${INSTANCE_ID}'`],
      WorkGroup: 'timeoff-import',
      QueryExecutionContext: { Database: 'connect_datalake', Catalog: 'AwsDataCatalog' },
    });
    // Equal jitter: 250 ms base, half fixed + half random (0.5).
    expect(timing.sleeps).toEqual([187]);
  });

  it('fails with the Athena reason when the query fails', async () => {
    athena.on(StartQueryExecutionCommand).resolves({ QueryExecutionId: 'q-1' });
    athena.on(GetQueryExecutionCommand).resolves({ QueryExecution: { Status: { State: 'FAILED', StateChangeReason: 'Insufficient Lake Formation permission(s) on users' } } });
    await expect(createAthenaRunner(settings, client(), fakeTiming(0)).run(USERS_QUERY)).rejects.toThrow(/Lake Formation/);
    // No parameters given: none sent.
    expect(athena.commandCalls(StartQueryExecutionCommand)[0]!.args[0].input.ExecutionParameters).toBeUndefined();
  });

  it('fails when the query does not finish in time', async () => {
    athena.on(StartQueryExecutionCommand).resolves({ QueryExecutionId: 'q-1' });
    athena.on(GetQueryExecutionCommand).resolves({ QueryExecution: { Status: { State: 'RUNNING' } } });
    await expect(createAthenaRunner({ ...settings, timeoutMs: 10_000 }, client(), fakeTiming(0)).run(USERS_QUERY)).rejects.toThrow(/did not finish/);
  });
});

describe('buildLookups', () => {
  it('runs the two published queries once each, filtered to the instance by parameter', async () => {
    const runner = new FakeAthena();
    await buildLookups(runner, INSTANCE_ID);
    expect(runner.queries.sort()).toEqual([SHIFT_ACTIVITIES_QUERY, USERS_QUERY].sort());
    expect(runner.parameters).toEqual([[`'${INSTANCE_ID}'`], [`'${INSTANCE_ID}'`]]);
    expect(USERS_QUERY).toBe('SELECT user_id, user_arn, directory_user_id, agent_username\nFROM users\nWHERE instance_id = ?');
    expect(SHIFT_ACTIVITIES_QUERY).toContain('RANK() OVER (PARTITION BY shift_activity_arn ORDER BY shift_activity_version DESC) recency');
    // The filter sits inside the ranking subquery, so the latest version is chosen per instance.
    expect(SHIFT_ACTIVITIES_QUERY).toMatch(/FROM shift_activities\n\s+WHERE instance_id = \?\n\) t\nWHERE recency = 1$/);
    expect([USERS_QUERY, SHIFT_ACTIVITIES_QUERY].join()).not.toContain(INSTANCE_ID);
  });

  it('refuses an instance id that is not a UUID before querying', async () => {
    const runner = new FakeAthena();
    await expect(buildLookups(runner, "x' OR '1'='1")).rejects.toThrow(/UUID/);
    expect(runner.queries).toEqual([]);
  });

  it('resolves names case-insensitively and scopes to the instance', async () => {
    const lookups = await buildLookups(new FakeAthena(), INSTANCE_ID);
    expect(lookups.resolveUser(' Agent007 ')).toEqual({ ok: true, value: 'user-007' });
    expect(lookups.resolveUser('agent001')).toEqual({ ok: true, value: 'user-001' }); // duplicate row collapsed
    expect(lookups.resolveUser('other.instance')).toMatchObject({ ok: false, code: 'UNKNOWN_USER' });
    expect(lookups.resolveUser('shared.name')).toMatchObject({ ok: false, code: 'AMBIGUOUS_USER' });
    expect(lookups.resolveActivity('VACATION')).toEqual({ ok: true, value: VACATION_ARN });
    expect(lookups.resolveActivity('sick leave')).toEqual({ ok: true, value: SICK_ARN });
    expect(lookups.resolveActivity('Break')).toMatchObject({ ok: false, code: 'NOT_A_TIME_OFF_ACTIVITY' });
    expect(lookups.resolveActivity('Annual Leave')).toMatchObject({ ok: false, code: 'AMBIGUOUS_ACTIVITY' });
    expect(lookups.resolveActivity('Sabbatical')).toMatchObject({ ok: false, code: 'UNKNOWN_ACTIVITY' });
  });

  it('reads the instance id out of a Connect ARN', () => {
    expect(instanceOfArn(`arn:aws:connect:us-east-1:111122223333:instance/${INSTANCE_ID}/agent/u1`)).toBe(INSTANCE_ID);
    expect(instanceOfArn('not-an-arn')).toBeUndefined();
    expect(instanceOfArn(undefined)).toBeUndefined();
  });
});
