/**
 * The CSV contract: streaming parse, header check, per-row validation, ISO 8601 -> epoch ms,
 * and the small CSV writer used for the results and errors files.
 *
 * Streaming: `readRows` turns a byte stream (the S3 GetObject body) into an async iterator of
 * rows. csv-parse is a Transform stream, so it only reads ahead by its internal buffer; the
 * consumer (the bounded pool in importer.ts) pulls the next row only when a slot is free, so
 * memory stays flat however large the migration file is.
 */
import { parse } from 'csv-parse';
import type { Readable } from 'node:stream';

export const REQUIRED_COLUMNS = ['agent_username', 'timeoff_activity_name', 'start_time', 'end_time'] as const;
export const OPTIONAL_COLUMNS = ['description', 'client_token'] as const;

/**
 * Alternative header names accepted for the required columns, so an export that follows the
 * original spec wording (external_user_key, activity) or a plain start/end works unchanged.
 */
export const COLUMN_ALIASES: Record<string, (typeof REQUIRED_COLUMNS)[number]> = {
  external_user_key: 'agent_username',
  activity: 'timeoff_activity_name',
  start: 'start_time',
  end: 'end_time',
};

/** The API's length limits for Description and ClientToken. */
export const MAX_DESCRIPTION = 500;
export const MAX_CLIENT_TOKEN = 500;

export interface RawRow {
  /** 1-based data row number (the header is row 0), as a spreadsheet user would count it. */
  rowNumber: number;
  agent_username: string;
  timeoff_activity_name: string;
  start_time: string;
  end_time: string;
  description: string;
  client_token: string;
}

export class CsvHeaderError extends Error {
  override name = 'CsvHeaderError';
}

/**
 * Yield rows from a CSV byte stream. The header must contain the four required columns;
 * unknown columns are ignored (so an errors file, which adds columns, can be fixed and
 * uploaded again as-is). Header names are matched case-insensitively, trimmed.
 */
export async function* readRows(body: Readable | AsyncIterable<Uint8Array | string>): AsyncGenerator<RawRow> {
  const parser = parse({
    bom: true,
    columns: (header: string[]) => {
      const raw = header.map((h) => h.trim().toLowerCase());
      // An alias is used only when the canonical column is absent, so both can never collide.
      const names = raw.map((h) => (COLUMN_ALIASES[h] && !raw.includes(COLUMN_ALIASES[h]) ? COLUMN_ALIASES[h] : h));
      const missing = REQUIRED_COLUMNS.filter((c) => !names.includes(c));
      if (missing.length) throw new CsvHeaderError(`CSV header is missing required column(s): ${missing.join(', ')}.`);
      return names;
    },
    skip_empty_lines: true,
    // A short row is reported as a validation error (missing field), not a parse failure.
    relax_column_count: true,
    trim: true,
  });

  const source = body as AsyncIterable<Uint8Array | string>;
  // Feed the parser from the source with backpressure, and surface source errors through it.
  const feeding = (async () => {
    try {
      for await (const chunk of source) {
        // The consumer stopped early: leaving the loop also closes the source.
        if (parser.destroyed) return;
        if (!parser.write(chunk)) {
          await new Promise<void>((resolve) => {
            const done = () => {
              parser.off('drain', done);
              parser.off('close', done);
              resolve();
            };
            parser.once('drain', done);
            parser.once('close', done);
          });
        }
      }
      if (!parser.destroyed) parser.end();
    } catch (error) {
      parser.destroy(error as Error);
    }
  })();

  let rowNumber = 0;
  try {
    for await (const record of parser as AsyncIterable<Record<string, string | undefined>>) {
      rowNumber++;
      yield {
        rowNumber,
        agent_username: record.agent_username ?? '',
        timeoff_activity_name: record.timeoff_activity_name ?? '',
        start_time: record.start_time ?? '',
        end_time: record.end_time ?? '',
        description: record.description ?? '',
        client_token: record.client_token ?? '',
      };
    }
  } finally {
    // The consumer stopped early (time budget, fatal error) or finished: stop reading.
    parser.destroy();
    if (typeof (body as Readable).destroy === 'function') (body as Readable).destroy();
    await feeding;
  }
}

// Date and time with an explicit UTC offset or Z. A local time with no offset is rejected:
// the importer cannot know which timezone an HR export meant, and guessing would shift leave
// by hours. Date-only values ("2027-01-04") are rejected for the same reason; export all-day
// leave as midnight-to-midnight in the agent's own offset.
const ISO_INSTANT = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,3}))?)?(Z|[+-]\d{2}:?\d{2})$/;

/** ISO 8601 instant with offset -> epoch milliseconds, or undefined when invalid. */
export function parseInstant(value: string): number | undefined {
  const m = ISO_INSTANT.exec(value);
  if (!m) return undefined;
  const [, y, mo, d, h, mi, s = '0'] = m;
  const year = Number(y), month = Number(mo), day = Number(d), hour = Number(h), minute = Number(mi), second = Number(s);
  // Reject calendar nonsense that Date.parse would silently roll over (2027-02-30 -> March 2).
  const probe = new Date(Date.UTC(year, month - 1, day));
  if (probe.getUTCFullYear() !== year || probe.getUTCMonth() !== month - 1 || probe.getUTCDate() !== day) return undefined;
  if (hour > 24 || minute > 59 || second > 59 || (hour === 24 && (minute > 0 || second > 0))) return undefined;
  const epoch = Date.parse(value.replace(/([+-]\d{2})(\d{2})$/, '$1:$2'));
  return Number.isFinite(epoch) ? epoch : undefined;
}

export interface ValidRow {
  rowNumber: number;
  userKey: string;
  activity: string;
  startAt: number;
  endAt: number;
  description?: string;
  clientToken?: string;
}

export interface RowError {
  code: string;
  reason: string;
}

/**
 * Check a row against the CSV contract and the API's documented window limits, so a bad
 * row is reported with a clear reason instead of a ValidationException.
 *   StartAt: no earlier than one year before now.   EndAt: after StartAt, at most 24 months ahead.
 */
export function validateRow(row: RawRow, now: number): ValidRow | RowError {
  for (const column of REQUIRED_COLUMNS) {
    if (!row[column]) return { code: 'MISSING_FIELD', reason: `${column} is required.` };
  }
  const startAt = parseInstant(row.start_time);
  if (startAt === undefined) return { code: 'INVALID_TIMESTAMP', reason: 'start_time must be ISO 8601 with a UTC offset, e.g. 2027-01-04T09:00:00Z.' };
  const endAt = parseInstant(row.end_time);
  if (endAt === undefined) return { code: 'INVALID_TIMESTAMP', reason: 'end_time must be ISO 8601 with a UTC offset, e.g. 2027-01-04T17:00:00Z.' };
  if (endAt <= startAt) return { code: 'END_NOT_AFTER_START', reason: 'end_time must be after start_time.' };

  const earliest = addUtcMonths(now, -12);
  const latest = addUtcMonths(now, 24);
  if (startAt < earliest) return { code: 'WINDOW_OUT_OF_RANGE', reason: 'start_time is more than one year in the past.' };
  if (endAt > latest) return { code: 'WINDOW_OUT_OF_RANGE', reason: 'end_time is more than 24 months in the future.' };

  if (row.description.length > MAX_DESCRIPTION) return { code: 'FIELD_TOO_LONG', reason: `description is longer than ${MAX_DESCRIPTION} characters.` };
  if (row.client_token.length > MAX_CLIENT_TOKEN) return { code: 'FIELD_TOO_LONG', reason: `client_token is longer than ${MAX_CLIENT_TOKEN} characters.` };

  return {
    rowNumber: row.rowNumber,
    userKey: row.agent_username,
    activity: row.timeoff_activity_name,
    startAt,
    endAt,
    ...(row.description ? { description: row.description } : {}),
    ...(row.client_token ? { clientToken: row.client_token } : {}),
  };
}

export function isRowError(value: ValidRow | RowError): value is RowError {
  return 'code' in value;
}

function addUtcMonths(epochMs: number, months: number): number {
  const d = new Date(epochMs);
  d.setUTCMonth(d.getUTCMonth() + months);
  return d.getTime();
}

/** RFC 4180 field quoting, plus a leading-apostrophe guard against spreadsheet formula injection. */
export function csvField(value: string | number | undefined): string {
  let text = value === undefined ? '' : String(value);
  if (/^[=+\-@\t\r]/.test(text)) text = `'${text}`;
  return /[",\r\n]/.test(text) ? `"${text.replace(/"/g, '""')}"` : text;
}

export function csvLine(values: (string | number | undefined)[]): string {
  return `${values.map(csvField).join(',')}\n`;
}
