/**
 * One import run: CSV rows in, time off requests filed, results/errors/summary out.
 *
 *   1. Build the two data lake lookup maps (two Athena queries, once).
 *   2. Stream rows through a bounded pool (default 5 in flight). Per row:
 *        validate -> resolve user + activity -> derive ClientToken -> consult the ledger ->
 *        CreateTimeOff (+ bounded GetTimeOff for the decision) -> record the outcome.
 *   3. Write the results manifest, the errors file (if any) and a JSON summary; alert.
 *
 * Every row ends in exactly one outcome and one line of the results manifest; failed and
 * rejected rows also get a line in the errors file with a code and reason. A row failure
 * never fails the run. The run itself stops early only for two reasons, both reported:
 *   - the Lambda time budget is nearly used (rows not yet started are left for a re-run), or
 *   - AccessDeniedException, which means every remaining row would fail the same way.
 */
import { isRowError, validateRow, type RawRow, type ValidRow } from './csv.js';
import { baseToken, tokenForGeneration } from './client-token.js';
import type { Lookups } from './athena-lookups.js';
import { planRow, type Ledger } from './ledger.js';
import { log, metrics } from './logger.js';
import type { Notifier } from './notifier.js';
import { forEachBounded } from './pool.js';
import { ERRORS_HEADER, LazyCsv, RESULTS_HEADER, type ReportStore } from './reports.js';
import { createThrottleGate, type RetryDeps, type RetryPolicy } from './retry.js';
import {
  describeApiError,
  fileAndAwaitDecision,
  type PollPolicy,
  type RuleFailureAction,
  type SchedulingApi,
  type ValidationResult,
} from './scheduling-client.js';

export interface ImportSettings {
  instanceId: string;
  ruleFailureAction: RuleFailureAction;
  concurrency: number;
  /** null turns decision polling off (rows are reported SUBMITTED). */
  poll: PollPolicy | null;
  retry: RetryPolicy;
}

export interface ImportDeps {
  api: SchedulingApi;
  ledger: Ledger;
  reports: ReportStore;
  notifier: Notifier;
  timing: RetryDeps;
  /** Wall clock used for window validation and timestamps. */
  now: () => number;
  /** Milliseconds left before the Lambda times out. */
  remainingMs: () => number;
  /** Stop starting new rows when less than this is left. */
  safetyMarginMs: number;
}

export interface ImportSource {
  bucket: string;
  key: string;
  /** Unique id for this run (the Lambda request id), used in output keys. */
  runId: string;
}

export interface RunCounts {
  rows: number;
  approved: number;
  skipped: number;
  pending: number;
  submitted: number;
  rejected: number;
  failed: number;
}

export interface RunSummary {
  source: string;
  runId: string;
  outcome: 'COMPLETED' | 'COMPLETED_WITH_ERRORS' | 'STOPPED' | 'FAILED';
  ruleFailureAction: RuleFailureAction;
  ledger: boolean;
  startedAt: string;
  finishedAt: string;
  counts: RunCounts;
  lookups?: { users: number; activities: number };
  resultsKey?: string;
  errorsKey?: string;
  summaryKey: string;
  stoppedAtRow?: number;
  stopReason?: string;
  fatalError?: string;
}

/** results/<name>.<runId>.csv etc., where <name> is the upload key without upload/ and .csv. */
export function outputKeys(key: string, runId: string) {
  const name = key.replace(/^upload\//, '').replace(/\.csv$/i, '');
  return {
    results: `results/${name}.${runId}.csv`,
    errors: `errors/${name}.${runId}.csv`,
    summary: `results/${name}.${runId}.summary.json`,
  };
}

const formatResults = (results: ValidationResult[]) => results.map((r) => `${r.code}/${r.severity}`).join(';');

export async function runImport(
  source: ImportSource,
  rows: AsyncIterable<RawRow>,
  loadLookups: () => Promise<Lookups>,
  settings: ImportSettings,
  deps: ImportDeps,
): Promise<RunSummary> {
  const keys = outputKeys(source.key, source.runId);
  const results = new LazyCsv(deps.reports, keys.results, RESULTS_HEADER);
  const errors = new LazyCsv(deps.reports, keys.errors, ERRORS_HEADER);
  const counts: RunCounts = { rows: 0, approved: 0, skipped: 0, pending: 0, submitted: 0, rejected: 0, failed: 0 };
  const startedAt = new Date(deps.now()).toISOString();
  const seen = new Map<string, number>();
  // One brake for the whole run: a throttle on any row pauses new calls from every row.
  const gate = createThrottleGate(deps.timing);
  let fatal: string | undefined;
  let lookups: Lookups | undefined;
  let stoppedAtRow: number | undefined;
  let stopReason: string | undefined;

  if (settings.ruleFailureAction === 'OVERRIDE') {
    log.warn('RuleFailureAction is OVERRIDE: failed balance and allowance rules are recorded as WARNING and the time off is approved.');
  }

  const fail = (row: RawRow, code: string, reason: string, validation: ValidationResult[] = [], timeOffId?: string, status = 'FAILED') => {
    if (status === 'REJECTED') counts.rejected++;
    else counts.failed++;
    results.write([row.rowNumber, row.agent_username, row.timeoff_activity_name, row.start_time, row.end_time, row.client_token, timeOffId, status, formatResults(validation), code]);
    errors.write([row.agent_username, row.timeoff_activity_name, row.start_time, row.end_time, row.description, row.client_token, row.rowNumber, code, reason, formatResults(validation)]);
  };

  const processRow = async (row: RawRow): Promise<void> => {
    counts.rows++;
    try {
      const checked = validateRow(row, deps.now());
      if (isRowError(checked)) return fail(row, checked.code, checked.reason);
      await fileRow(row, checked);
    } catch (error) {
      // Ledger or unexpected failure on one row: report it, keep the batch going.
      const { code, reason } = describeApiError(error);
      log.error('Row failed unexpectedly', { row: row.rowNumber, error: code });
      fail(row, code, reason);
    }
  };

  const fileRow = async (row: RawRow, valid: ValidRow): Promise<void> => {
    const user = lookups!.resolveUser(valid.userKey);
    if (!user.ok) return fail(row, user.code, user.reason);
    const activity = lookups!.resolveActivity(valid.activity);
    if (!activity.ok) return fail(row, activity.code, activity.reason);

    const body = {
      instanceId: settings.instanceId,
      userId: user.value,
      shiftActivityId: activity.value,
      startAt: valid.startAt,
      endAt: valid.endAt,
      ...(valid.description ? { description: valid.description } : {}),
      ruleFailureAction: settings.ruleFailureAction,
    };
    const rowKey = baseToken(body, valid.clientToken);

    // The same request twice in one file would be one time off with two result lines;
    // report the repeat so the source data can be cleaned.
    const firstRow = seen.get(rowKey);
    if (firstRow !== undefined) return fail(row, 'DUPLICATE_ROW', `Same time off as row ${firstRow}.`);
    seen.set(rowKey, row.rowNumber);

    const requestHash = baseToken(body);
    const plan = planRow(await deps.ledger.get(rowKey), requestHash);
    if (plan.action === 'conflict') {
      return fail(
        row,
        'CLIENT_TOKEN_REUSED',
        `client_token was imported before (row ${plan.entry.rowNumber} of ${plan.entry.sourceKey}, status ${plan.entry.status}) with different agent, activity, times or description. To replace it, cancel the earlier time off in Connect if needed and use a new client_token.`,
        undefined,
        plan.entry.timeOffId,
      );
    }
    if (plan.action === 'skip') {
      counts.skipped++;
      results.write([row.rowNumber, row.agent_username, row.timeoff_activity_name, row.start_time, row.end_time, row.client_token, plan.entry.timeOffId, plan.entry.status, plan.entry.codes, 'ALREADY_IMPORTED']);
      return;
    }

    const clientToken = tokenForGeneration(rowKey, plan.generation);
    const record = (status: string, timeOffId?: string, codes?: string) =>
      deps.ledger.put({
        rowKey,
        requestHash,
        generation: plan.generation,
        clientToken,
        status,
        ...(timeOffId ? { timeOffId } : {}),
        ...(codes ? { codes } : {}),
        sourceKey: source.key,
        rowNumber: row.rowNumber,
        updatedAt: new Date(deps.now()).toISOString(),
      });

    let decision;
    try {
      await gate.wait();
      decision = await fileAndAwaitDecision(deps.api, { ...body, clientToken }, { retry: settings.retry, poll: settings.poll, deps: deps.timing, gate });
    } catch (error) {
      const { code, reason } = describeApiError(error);
      if (code === 'AccessDeniedException') fatal ??= 'AccessDeniedException from connect-scheduling: check the importer role and the instance id.';
      log.warn('CreateTimeOff failed', { row: row.rowNumber, error: code });
      await record('FAILED', undefined, code);
      return fail(row, code, reason);
    }

    const codes = formatResults(decision.validationResults);
    await record(decision.status, decision.timeOffId, codes);
    switch (decision.status) {
      case 'APPROVED':
        counts.approved++;
        break;
      case 'REJECTED': {
        // Carry the decisive code through: the ERROR-severity results are why it was rejected.
        const decisive = decision.validationResults.filter((r) => r.severity === 'ERROR').map((r) => r.code);
        const code = decisive.join(';') || decision.validationResults.map((r) => r.code).join(';') || 'REJECTED';
        return fail(row, code, 'Connect rejected the time off request.', decision.validationResults, decision.timeOffId, 'REJECTED');
      }
      case 'CANCELLED':
        // The ClientToken found an earlier import of this row that someone has since
        // cancelled in Connect. A cancellation is a decision, so the importer does not
        // silently re-create it; give the row a new client_token to file it again.
        return fail(
          row,
          'TIME_OFF_CANCELLED',
          'This row was imported before and the time off was cancelled in Connect. Set a new client_token to file it again.',
          decision.validationResults,
          decision.timeOffId,
          'CANCELLED',
        );
      case 'PENDING':
        counts.pending++;
        break;
      default:
        counts.submitted++;
    }
    const note = decision.status === 'PENDING' ? 'STILL_PENDING: upload again later to read the decision' : '';
    results.write([row.rowNumber, row.agent_username, row.timeoff_activity_name, row.start_time, row.end_time, row.client_token, decision.timeOffId, decision.status, codes, note]);
  };

  const shouldStop = () => {
    if (fatal) {
      stopReason = fatal;
      return true;
    }
    if (deps.remainingMs() < deps.safetyMarginMs) {
      stopReason = 'Lambda time budget nearly used';
      return true;
    }
    return false;
  };

  try {
    lookups = await loadLookups();
    const { stoppedAt } = await forEachBounded(rows, settings.concurrency, processRow, shouldStop);
    stoppedAtRow = stoppedAt?.rowNumber;
  } catch (error) {
    // Lookups unavailable, unreadable CSV, or a bad header: nothing (more) can be filed.
    fatal = `${(error as Error).name}: ${(error as Error).message}`;
    log.error('Import run failed', { error: (error as Error).name });
  } finally {
    await Promise.all([results.close(), errors.close()]);
  }

  const problems = counts.failed + counts.rejected;
  const outcome: RunSummary['outcome'] =
    fatal && stoppedAtRow === undefined ? 'FAILED' : stoppedAtRow !== undefined ? 'STOPPED' : problems ? 'COMPLETED_WITH_ERRORS' : 'COMPLETED';

  const summary: RunSummary = {
    source: `s3://${source.bucket}/${source.key}`,
    runId: source.runId,
    outcome,
    ruleFailureAction: settings.ruleFailureAction,
    ledger: deps.ledger.enabled,
    startedAt,
    finishedAt: new Date(deps.now()).toISOString(),
    counts,
    ...(lookups ? { lookups: { users: lookups.userCount, activities: lookups.activityCount } } : {}),
    ...(results.opened ? { resultsKey: keys.results } : {}),
    ...(errors.opened ? { errorsKey: keys.errors } : {}),
    summaryKey: keys.summary,
    ...(stoppedAtRow !== undefined ? { stoppedAtRow, stopReason } : {}),
    ...(fatal ? { fatalError: fatal } : {}),
  };

  await deps.reports.putObject(keys.summary, `${JSON.stringify(summary, null, 2)}\n`, 'application/json');
  metrics({ RowsRead: counts.rows, Approved: counts.approved, AlreadyImported: counts.skipped, Pending: counts.pending, Rejected: counts.rejected, Failed: counts.failed, RunsStopped: outcome === 'STOPPED' || outcome === 'FAILED' ? 1 : 0 });
  log.info('Import run finished', { outcome, ...counts, sourceKey: source.key, summaryKey: keys.summary });
  if (outcome !== 'COMPLETED') {
    // The files are already written; a failed alert must not turn a finished run into an error.
    await deps.notifier.notify(summary).catch((error: Error) => log.error('Failure alert not sent', { error: error.name }));
  }
  return summary;
}
