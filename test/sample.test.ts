/** The shipped sample file behaves as the README says: 6 rows filed, 6 reported. */
import { createReadStream } from 'node:fs';
import { beforeEach, expect, it, vi } from 'vitest';
import { buildLookups } from '../src/lib/athena-lookups.js';
import { readRows } from '../src/lib/csv.js';
import { runImport } from '../src/lib/importer.js';
import { activityArn, deps, FakeAthena, FakeScheduling, INSTANCE_ID, settings, userArn } from './fakes.js';

beforeEach(() => {
  vi.spyOn(process.stdout, 'write').mockImplementation(() => true);
});

it('imports the sample CSV with the documented outcome per row', async () => {
  const users = ['jsmith', 'mgarcia', 'akhan', 'lchen'].map((u) => ({ user_id: `id-${u}`, user_arn: userArn(`id-${u}`), directory_user_id: u, agent_username: u }));
  const activities = [
    { shift_activity_arn: activityArn('vacation'), shift_activity_name: 'Vacation', type: 'LEAVE' },
    { shift_activity_arn: activityArn('sick'), shift_activity_name: 'Sick Leave', type: 'LEAVE' },
  ];
  // Sequential, so the overlap with row 1 is deterministic.
  const d = deps({ api: new FakeScheduling() });
  const summary = await runImport(
    { bucket: 'b', key: 'upload/timeoff-import-sample.csv', runId: 'r' },
    readRows(createReadStream('samples/timeoff-import-sample.csv')),
    () => buildLookups(new FakeAthena({ users, activities }), INSTANCE_ID),
    settings({ concurrency: 1 }),
    d,
  );
  expect(summary.counts).toMatchObject({ rows: 12, approved: 6, rejected: 1, failed: 5 });
  expect(d.reports.rows('errors/').map((e) => e.error_code)).toEqual([
    'UNKNOWN_USER',
    'UNKNOWN_ACTIVITY',
    'INVALID_TIMESTAMP',
    'INVALID_TIMESTAMP',
    'END_NOT_AFTER_START',
    'CONFLICTING_TIME_OFF_REQUEST',
  ]);
});
