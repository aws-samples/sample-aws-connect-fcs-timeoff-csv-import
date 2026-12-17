import { Readable } from 'node:stream';
import { describe, expect, it } from 'vitest';
import { csvField, csvLine, isRowError, parseInstant, readRows, validateRow, type RawRow } from '../src/lib/csv.js';
import { NOW } from './fakes.js';

const raw = (overrides: Partial<RawRow> = {}): RawRow => ({
  rowNumber: 1,
  agent_username: 'agent001',
  timeoff_activity_name: 'Vacation',
  start_time: '2027-01-04T09:00:00Z',
  end_time: '2027-01-04T17:00:00Z',
  description: '',
  client_token: '',
  ...overrides,
});

const collect = async (text: string) => {
  const rows: RawRow[] = [];
  for await (const row of readRows(Readable.from([text]))) rows.push(row);
  return rows;
};

describe('parseInstant', () => {
  it('converts ISO 8601 with an offset to epoch milliseconds', () => {
    expect(parseInstant('2027-01-04T09:00:00Z')).toBe(Date.UTC(2027, 0, 4, 9));
    expect(parseInstant('2027-01-04T09:00Z')).toBe(Date.UTC(2027, 0, 4, 9));
    expect(parseInstant('2027-01-04T09:00:00.250Z')).toBe(Date.UTC(2027, 0, 4, 9, 0, 0, 250));
    expect(parseInstant('2027-01-04T10:00:00+01:00')).toBe(Date.UTC(2027, 0, 4, 9));
    expect(parseInstant('2027-01-04T04:00:00-0500')).toBe(Date.UTC(2027, 0, 4, 9));
  });

  it('rejects values without an offset, date-only values, and impossible dates', () => {
    for (const bad of ['2027-01-04T09:00:00', '2027-01-04', '2027-02-30T09:00:00Z', '2027-13-01T00:00:00Z', '2027-01-04T25:00:00Z', '04/01/2027 09:00', '']) {
      expect(parseInstant(bad)).toBeUndefined();
    }
  });
});

describe('validateRow', () => {
  it('returns the epoch window and optional fields for a good row', () => {
    expect(validateRow(raw({ description: 'Migrated', client_token: 'hr-1' }), NOW)).toEqual({
      rowNumber: 1,
      userKey: 'agent001',
      activity: 'Vacation',
      startAt: Date.UTC(2027, 0, 4, 9),
      endAt: Date.UTC(2027, 0, 4, 17),
      description: 'Migrated',
      clientToken: 'hr-1',
    });
  });

  it.each([
    [{ agent_username: '' }, 'MISSING_FIELD'],
    [{ timeoff_activity_name: '' }, 'MISSING_FIELD'],
    [{ end_time: 'tomorrow' }, 'INVALID_TIMESTAMP'],
    [{ end_time: '2027-01-04T09:00:00Z' }, 'END_NOT_AFTER_START'],
    [{ start_time: '2025-12-01T09:00:00Z' }, 'WINDOW_OUT_OF_RANGE'],
    [{ end_time: '2029-01-04T17:00:00Z' }, 'WINDOW_OUT_OF_RANGE'],
    [{ description: 'x'.repeat(501) }, 'FIELD_TOO_LONG'],
    [{ client_token: 'x'.repeat(501) }, 'FIELD_TOO_LONG'],
  ])('rejects %o with %s', (overrides, code) => {
    const result = validateRow(raw(overrides), NOW);
    expect(isRowError(result) && result.code).toBe(code);
  });
});

describe('readRows', () => {
  it('numbers data rows from 1, trims, strips a BOM and ignores unknown columns', async () => {
    const rows = await collect('﻿Agent_Username , timeoff_activity_name,start_time,end_time,extra\n agent001 ,Vacation,a,b,zzz\n\nagent002,Sick Leave,c,d,\n');
    expect(rows).toEqual([
      { rowNumber: 1, agent_username: 'agent001', timeoff_activity_name: 'Vacation', start_time: 'a', end_time: 'b', description: '', client_token: '' },
      { rowNumber: 2, agent_username: 'agent002', timeoff_activity_name: 'Sick Leave', start_time: 'c', end_time: 'd', description: '', client_token: '' },
    ]);
  });

  it('handles quoted fields with commas and newlines', async () => {
    const rows = await collect('agent_username,timeoff_activity_name,start_time,end_time,description\nagent001,Vacation,a,b,"Line one, and\nline two"\n');
    expect(rows[0]!.description).toBe('Line one, and\nline two');
  });

  it('treats a short row as missing fields rather than a parse failure', async () => {
    const rows = await collect('agent_username,timeoff_activity_name,start_time,end_time\nagent001,Vacation\n');
    expect(rows[0]).toMatchObject({ agent_username: 'agent001', start_time: '', end_time: '' });
  });

  it('rejects a header without the required columns', async () => {
    await expect(collect('user,type,from,to\na,b,c,d\n')).rejects.toThrow(/agent_username, timeoff_activity_name, start_time, end_time/);
  });

  it('surfaces a failing source stream as an error', async () => {
    async function* broken() {
      yield 'agent_username,timeoff_activity_name,start_time,end_time\n';
      throw new Error('connection reset');
    }
    const rows: RawRow[] = [];
    await expect((async () => { for await (const r of readRows(broken())) rows.push(r); })()).rejects.toThrow('connection reset');
  });
});

describe('csv writer', () => {
  it('quotes per RFC 4180', () => {
    expect(csvLine(['a', 'b,c', 'say "hi"', 3, undefined])).toBe('a,"b,c","say ""hi""",3,\n');
  });

  it('defuses spreadsheet formulas', () => {
    expect(csvField('=HYPERLINK("x")')).toBe(`"'=HYPERLINK(""x"")"`);
    expect(csvField('+1')).toBe("'+1");
    expect(csvField('@SUM')).toBe("'@SUM");
  });
});
