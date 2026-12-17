/**
 * Structured JSON logging and CloudWatch Embedded Metric Format (EMF) metrics.
 *
 * A time off file is personal data (who is absent, when, and often why). The importer logs
 * row numbers, counts and result codes only; it never passes usernames, descriptions or
 * timestamps from the CSV to the logger. The deny list below is a second line of defence
 * for any field that slips through, not the primary control.
 *
 * Metrics use EMF rather than PutMetricData: one log line becomes a metric with no extra API
 * call or IAM action.
 */

const REDACTED_KEYS = /(user.?name|external.?user|email|description|reason.?text|token|first.?name|last.?name)/i;

type Level = 'INFO' | 'WARN' | 'ERROR';
type Fields = Record<string, unknown>;

export const METRIC_NAMESPACE = 'TimeOffCsvImport';

function redact(fields: Fields): Fields {
  return Object.fromEntries(
    Object.entries(fields).map(([key, value]) => [key, REDACTED_KEYS.test(key) ? '[redacted]' : value]),
  );
}

function write(level: Level, message: string, fields: Fields = {}): void {
  const line = { level, message, timestamp: new Date().toISOString(), ...redact(fields) };
  // Lambda ships stdout to CloudWatch Logs; one JSON object per line keeps Logs Insights queries simple.
  process.stdout.write(`${JSON.stringify(line)}\n`);
}

export const log = {
  info: (message: string, fields?: Fields) => write('INFO', message, fields),
  warn: (message: string, fields?: Fields) => write('WARN', message, fields),
  error: (message: string, fields?: Fields) => write('ERROR', message, fields),
};

/** Emit a set of run counters as one EMF line with no dimensions (one importer, one stack). */
export function metrics(values: Record<string, number>): void {
  const emf = {
    _aws: {
      Timestamp: Date.now(),
      CloudWatchMetrics: [
        { Namespace: METRIC_NAMESPACE, Dimensions: [[]], Metrics: Object.keys(values).map((Name) => ({ Name, Unit: 'Count' })) },
      ],
    },
    ...values,
  };
  process.stdout.write(`${JSON.stringify(emf)}\n`);
}
