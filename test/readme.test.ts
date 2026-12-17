/** The CSV examples in the README must be accepted by the importer exactly as written. */
import { readFileSync } from 'node:fs';
import { Readable } from 'node:stream';
import { describe, expect, it } from 'vitest';
import { isRowError, readRows, validateRow } from '../src/lib/csv.js';

const readme = readFileSync(new URL('../README.md', import.meta.url), 'utf8');
const csvBlocks = [...readme.matchAll(/```csv\n([\s\S]*?)```/g)].map((m) => m[1]!);
const NOW = Date.parse('2026-12-01T00:00:00Z');

async function rows(text: string) {
  const out = [];
  for await (const row of readRows(Readable.from([text]))) out.push(row);
  return out;
}

describe('README examples', () => {
  it('the HR export example is fully valid', async () => {
    const block = csvBlocks.find((b) => b.includes('HR-100231'));
    expect(block).toBeDefined();
    const parsed = await rows(block!);
    expect(parsed).toHaveLength(3);
    const checked = parsed.map((r) => validateRow(r, NOW));
    expect(checked.filter(isRowError)).toEqual([]);
    // A full week, a half day, and one UTC day, as the text says.
    const hours = checked.map((r) => (isRowError(r) ? 0 : (r.endAt - r.startAt) / 3_600_000));
    expect(hours).toEqual([120, 4, 24]);
  });

  it('the usage example rows parse, with the two bad rows failing only at lookup', async () => {
    const block = csvBlocks.find((b) => b.startsWith('agent_username') && b.includes('not.a.real.agent'));
    const checked = (await rows(block!)).map((r) => validateRow(r, NOW));
    expect(checked.filter(isRowError)).toEqual([]);
  });

  it('the Excel BOM and a quoted comma are handled', async () => {
    const parsed = await rows('﻿agent_username,timeoff_activity_name,start_time,end_time,description\njsmith,Vacation,2027-03-01T00:00:00Z,2027-03-02T00:00:00Z,"Migrated, wave 1"\n');
    expect(parsed[0]).toMatchObject({ agent_username: 'jsmith', description: 'Migrated, wave 1' });
  });

  it('Excel default date text is rejected, as the README warns', async () => {
    const [row] = await rows('agent_username,timeoff_activity_name,start_time,end_time\njsmith,Vacation,3/1/2027 0:00,3/2/2027 0:00\n');
    expect(validateRow(row!, NOW)).toMatchObject({ code: 'INVALID_TIMESTAMP' });
  });
});
