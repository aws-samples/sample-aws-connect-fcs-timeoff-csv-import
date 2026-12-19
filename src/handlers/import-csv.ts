/**
 * Lambda entry point: one S3 ObjectCreated event for upload/*.csv -> one import run.
 *
 * Wiring only. Configuration is validated before anything is read, AWS clients are created
 * once per container, and the CSV is streamed straight from the GetObject body into the
 * importer, never buffered whole.
 */
import { GetObjectCommand, S3Client } from '@aws-sdk/client-s3';
import type { Context, S3Event } from 'aws-lambda';
import type { Readable } from 'node:stream';
import { buildLookups, createAthenaRunner } from '../lib/athena-lookups.js';
import { boolEnv, ConfigError, enumEnv, intEnv, optionalEnv, requireEnv } from '../lib/config.js';
import { readRows } from '../lib/csv.js';
import { runImport, type ImportDeps, type ImportSettings, type RunSummary } from '../lib/importer.js';
import { createDynamoLedger, noLedger } from '../lib/ledger.js';
import { log } from '../lib/logger.js';
import { createSnsNotifier, noNotifier } from '../lib/notifier.js';
import { createS3ReportStore } from '../lib/reports.js';
import { DEFAULT_RETRY, realDeps } from '../lib/retry.js';
import { createSchedulingApi, readPolicy, RULE_FAILURE_ACTIONS, type PollPolicy } from '../lib/scheduling-client.js';

const s3 = new S3Client({});
const api = createSchedulingApi();

// Stop starting rows early enough for the last ones to finish: the last create's retries,
// its decision read after the delay, rate-limit turns for the rows in
// flight, and 30 s to write the files. Reads of earlier rows come due at the rate the
// creates went out; re-reads of PENDING rows stop at their own deadline (importer.ts).
export function safetyMarginMs(settings: Pick<ImportSettings, 'concurrency' | 'apiRatePerSecond' | 'poll'>): number {
  const poll: PollPolicy = settings.poll ?? { delaysMs: [], budgetMs: 0 };
  const callsPerRow = 1 + poll.delaysMs.length;
  const queueMs = (settings.concurrency * callsPerRow * 1_000) / (settings.apiRatePerSecond ?? 2);
  return DEFAULT_RETRY.budgetMs + poll.budgetMs + queueMs + 30_000;
}

export function readSettings(): { settings: ImportSettings; env: Record<string, string | undefined> } {
  const instanceId = requireEnv('INSTANCE_ID');
  if (!/^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/.test(instanceId)) {
    throw new ConfigError('INSTANCE_ID must be a Connect instance id (a UUID).');
  }
  return {
    settings: {
      instanceId,
      ruleFailureAction: enumEnv('RULE_FAILURE_ACTION', RULE_FAILURE_ACTIONS, 'REJECT'),
      concurrency: intEnv('CONCURRENCY', 5, { min: 1, max: 20 }),
      poll: boolEnv('POLL_DECISIONS', true) ? readPolicy(intEnv('DECISION_READ_DELAY_SECONDS', 90, { min: 0, max: 300 }) * 1_000) : null,
      retry: DEFAULT_RETRY,
      apiRatePerSecond: intEnv('API_RATE_PER_SECOND', 2, { min: 1, max: 50 }),
    },
    env: {
      bucket: requireEnv('IMPORT_BUCKET'),
      bucketOwner: requireEnv('BUCKET_OWNER_ACCOUNT_ID'),
      workGroup: requireEnv('ATHENA_WORKGROUP'),
      database: requireEnv('DATA_LAKE_DATABASE'),
      catalog: optionalEnv('DATA_LAKE_CATALOG'),
      ledgerTable: optionalEnv('LEDGER_TABLE'),
      topicArn: optionalEnv('ALERT_TOPIC_ARN'),
    },
  };
}

/** S3 event keys are URL-encoded, with spaces as "+". */
export const decodeKey = (key: string) => decodeURIComponent(key.replace(/\+/g, ' '));

export async function handler(event: S3Event, context: Context): Promise<RunSummary[]> {
  const { settings, env } = readSettings();
  const ledgerDays = intEnv('LEDGER_RETENTION_DAYS', 400, { min: 1, max: 3650 });
  const summaries: RunSummary[] = [];

  for (const record of event.Records ?? []) {
    const bucket = record.s3.bucket.name;
    const key = decodeKey(record.s3.object.key);
    // The notification filter already limits this to upload/*.csv in our bucket; check again
    // so a mis-wired trigger can never make the importer read or write elsewhere.
    if (bucket !== env.bucket || !key.startsWith('upload/') || !key.toLowerCase().endsWith('.csv')) {
      log.warn('Ignoring object outside upload/*.csv', { bucket, key });
      continue;
    }

    const deps: ImportDeps = {
      api,
      ledger: env.ledgerTable ? createDynamoLedger(env.ledgerTable, ledgerDays) : noLedger,
      reports: createS3ReportStore(bucket, env.bucketOwner!, s3),
      notifier: env.topicArn ? createSnsNotifier(env.topicArn) : noNotifier,
      timing: realDeps,
      now: Date.now,
      remainingMs: () => context.getRemainingTimeInMillis(),
      safetyMarginMs: safetyMarginMs(settings),
    };

    // ExpectedBucketOwner: refuse to read or write if the bucket ever belongs to another account.
    const object = await s3.send(new GetObjectCommand({ Bucket: bucket, Key: key, ExpectedBucketOwner: env.bucketOwner }));
    const runner = createAthenaRunner({ workGroup: env.workGroup!, database: env.database!, ...(env.catalog ? { catalog: env.catalog } : {}) });
    const summary = await runImport(
      { bucket, key, runId: context.awsRequestId },
      readRows(object.Body as Readable),
      () => buildLookups(runner, settings.instanceId),
      settings,
      deps,
    );
    summaries.push(summary);
  }
  return summaries;
}
