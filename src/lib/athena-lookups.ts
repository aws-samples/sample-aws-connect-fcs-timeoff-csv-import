/**
 * Identity and activity resolution from the Amazon Connect analytics data lake.
 *
 * A CSV from HR or a legacy WFM names people and leave types; CreateTimeOff needs a UserId
 * and a ShiftActivityId. The data lake already holds both mappings, so the importer runs two
 * Athena queries ONCE per run, builds in-memory maps, and resolves every row against them.
 * It never queries per row: that would cost one Athena query (seconds, and a scan charge)
 * for every line of a migration file.
 *
 * The two queries are the published ones (see README) with one addition each:
 *   - Instance scoping. A data lake can hold several Connect instances, so both queries filter
 *     on instance_id = ConnectInstanceId. The id is passed as an Athena execution parameter,
 *     never spliced into the SQL text. As a backstop, rows whose ARN names a different
 *     instance (arn:...:instance/<id>/...) are still dropped.
 * Post-processing here:
 *   - Case-insensitive, trimmed matching, so "JSmith" in an HR export matches "jsmith".
 *   - Ambiguity is an error, not a guess. If one name maps to more than one distinct
 *     user_id (or activity ARN), rows using that name are reported AMBIGUOUS_* rather than
 *     filed against a possibly wrong person. Duplicate rows for the SAME id are collapsed.
 *   - Only LEAVE activities are time off activities; CreateTimeOff rejects anything else,
 *     so a match on a PRODUCTIVE or NON_PRODUCTIVE activity is reported up front.
 */
import {
  AthenaClient,
  GetQueryExecutionCommand,
  GetQueryResultsCommand,
  StartQueryExecutionCommand,
} from '@aws-sdk/client-athena';
import { log } from './logger.js';
import { realDeps, type RetryDeps } from './retry.js';

export const USERS_QUERY = `SELECT user_id, user_arn, directory_user_id, agent_username
FROM users
WHERE instance_id = ?`;

export const SHIFT_ACTIVITIES_QUERY = `SELECT
  shift_activity_arn
, shift_activity_name
, shift_activity_version
, type
, sub_type
, is_adherence_tracked
, is_paid
, last_updated_timestamp
FROM (
  SELECT *,
    RANK() OVER (PARTITION BY shift_activity_arn ORDER BY shift_activity_version DESC) recency
  FROM shift_activities
  WHERE instance_id = ?
) t
WHERE recency = 1`;

export type Row = Record<string, string | undefined>;

/**
 * Runs one SQL statement and returns every result row keyed by column name. `parameters`
 * fill the statement's `?` placeholders in order, as Athena execution parameters (SQL
 * literals, so a string is passed with its single quotes).
 */
export interface QueryRunner {
  run(sql: string, parameters?: string[]): Promise<Row[]>;
}

export class AthenaQueryError extends Error {
  override name = 'AthenaQueryError';
}

export interface AthenaSettings {
  workGroup: string;
  database: string;
  catalog?: string;
  /** Longest a query may run before the run fails. The two lookups normally take seconds. */
  timeoutMs?: number;
}

export function createAthenaRunner(settings: AthenaSettings, client = new AthenaClient({}), deps: RetryDeps = realDeps): QueryRunner {
  const timeoutMs = settings.timeoutMs ?? 300_000;
  return {
    async run(sql, parameters) {
      const started = await client.send(
        new StartQueryExecutionCommand({
          QueryString: sql,
          ...(parameters?.length ? { ExecutionParameters: parameters } : {}),
          // The workgroup enforces the results location, encryption and a bytes-scanned cap.
          WorkGroup: settings.workGroup,
          QueryExecutionContext: { Database: settings.database, ...(settings.catalog ? { Catalog: settings.catalog } : {}) },
        }),
      );
      const id = started.QueryExecutionId;
      if (!id) throw new AthenaQueryError('Athena returned no QueryExecutionId.');

      const begin = deps.now();
      for (let delay = 250; ; delay = Math.min(delay * 2, 4_000)) {
        const { QueryExecution } = await client.send(new GetQueryExecutionCommand({ QueryExecutionId: id }));
        const state = QueryExecution?.Status?.State;
        if (state === 'SUCCEEDED') break;
        if (state === 'FAILED' || state === 'CANCELLED') {
          throw new AthenaQueryError(`Athena query ${id} ${state}: ${QueryExecution?.Status?.StateChangeReason ?? 'no reason given'}`);
        }
        if (deps.now() - begin + delay > timeoutMs) throw new AthenaQueryError(`Athena query ${id} did not finish within ${timeoutMs} ms.`);
        // Capped exponential polling with "equal jitter": half fixed, half random.
        await deps.sleep(Math.floor(delay / 2 + deps.random() * (delay / 2)));
      }

      const rows: Row[] = [];
      let columns: string[] | undefined;
      let nextToken: string | undefined;
      let first = true;
      do {
        const page = await client.send(new GetQueryResultsCommand({ QueryExecutionId: id, NextToken: nextToken, MaxResults: 1000 }));
        columns ??= (page.ResultSet?.ResultSetMetadata?.ColumnInfo ?? []).map((c) => c.Name ?? '');
        const data = page.ResultSet?.Rows ?? [];
        // For a SELECT, the first row of the first page repeats the column names.
        for (const [index, row] of data.entries()) {
          if (first && index === 0) continue;
          const values = row.Data ?? [];
          rows.push(Object.fromEntries(columns.map((name, i) => [name, values[i]?.VarCharValue])));
        }
        first = false;
        nextToken = page.NextToken;
      } while (nextToken);
      return rows;
    },
  };
}

export type Resolution<T> = { ok: true; value: T } | { ok: false; code: string; reason: string };

export interface Lookups {
  resolveUser(name: string): Resolution<string>;
  resolveActivity(name: string): Resolution<string>;
  readonly userCount: number;
  readonly activityCount: number;
}

const normalise = (value: string) => value.trim().toLowerCase();

/** The instance id inside a Connect ARN, or undefined when the ARN has none. */
export function instanceOfArn(arn: string | undefined): string | undefined {
  return arn ? /:instance\/([^/]+)/.exec(arn)?.[1] : undefined;
}

function inInstance(arn: string | undefined, instanceId: string): boolean {
  const owner = instanceOfArn(arn);
  return owner === undefined || owner === instanceId;
}

const UUID = /^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/;

/** Build both maps. Exactly two Athena queries, run in parallel, once per import run. */
export async function buildLookups(runner: QueryRunner, instanceId: string): Promise<Lookups> {
  // Checked again here (the handler already validates it) because it becomes a SQL literal.
  if (!UUID.test(instanceId)) throw new AthenaQueryError('Connect instance id must be a lowercase UUID.');
  const scope = [`'${instanceId}'`];
  const [userRows, activityRows] = await Promise.all([runner.run(USERS_QUERY, scope), runner.run(SHIFT_ACTIVITIES_QUERY, scope)]);

  const users = new Map<string, Set<string>>();
  for (const row of userRows) {
    if (!row.agent_username || !row.user_id || !inInstance(row.user_arn, instanceId)) continue;
    const key = normalise(row.agent_username);
    users.set(key, (users.get(key) ?? new Set()).add(row.user_id));
  }

  const activities = new Map<string, Map<string, string>>();
  for (const row of activityRows) {
    if (!row.shift_activity_name || !row.shift_activity_arn || !inInstance(row.shift_activity_arn, instanceId)) continue;
    const key = normalise(row.shift_activity_name);
    const byArn = activities.get(key) ?? new Map<string, string>();
    byArn.set(row.shift_activity_arn, (row.type ?? '').toUpperCase());
    activities.set(key, byArn);
  }

  log.info('Built data lake lookups', { users: users.size, activities: activities.size });

  return {
    userCount: users.size,
    activityCount: activities.size,
    resolveUser(name) {
      const ids = users.get(normalise(name));
      if (!ids) return { ok: false, code: 'UNKNOWN_USER', reason: 'agent_username does not match any agent_username in the data lake users table.' };
      if (ids.size > 1) return { ok: false, code: 'AMBIGUOUS_USER', reason: `agent_username matches ${ids.size} different users.` };
      return { ok: true, value: [...ids][0]! };
    },
    resolveActivity(name) {
      const byArn = activities.get(normalise(name));
      if (!byArn) return { ok: false, code: 'UNKNOWN_ACTIVITY', reason: 'timeoff_activity_name does not match any shift_activity_name in the data lake shift_activities table.' };
      const leave = [...byArn].filter(([, type]) => type === 'LEAVE');
      if (leave.length === 0) return { ok: false, code: 'NOT_A_TIME_OFF_ACTIVITY', reason: 'timeoff_activity_name is not a time off (LEAVE) shift activity.' };
      if (leave.length > 1) return { ok: false, code: 'AMBIGUOUS_ACTIVITY', reason: `timeoff_activity_name matches ${leave.length} different time off activities.` };
      return { ok: true, value: leave[0]![0] };
    },
  };
}
