/**
 * Optional audit / idempotency ledger (DynamoDB), one item per row identity (base token).
 *
 * ClientToken alone already prevents duplicates. The ledger adds two things a migration
 * needs:
 *   1. Re-runs retry ONLY what still needs work. A row the ledger records as APPROVED is
 *      skipped without calling the API; a row that errored, is PENDING, or was REJECTED is
 *      sent again.
 *   2. An audit trail: which file and row created which TimeOffId, with which outcome.
 *
 * The ledger records what the importer observed. If someone later cancels an imported time
 * off in Connect, the ledger still says APPROVED and a re-run will not re-create it; that is
 * deliberate (a cancellation is a decision), and is documented in the README.
 */
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { DynamoDBDocumentClient, GetCommand, PutCommand } from '@aws-sdk/lib-dynamodb';

export interface LedgerEntry {
  /** Base token: the row's stable identity. */
  rowKey: string;
  /**
   * Hash of the resolved request (user, activity, window, description, RuleFailureAction).
   * Differs from rowKey only when the CSV supplies client_token; it lets a re-run notice that
   * the same client_token now carries different details.
   */
  requestHash?: string;
  generation: number;
  clientToken: string;
  status: string;
  timeOffId?: string;
  codes?: string;
  sourceKey: string;
  rowNumber: number;
  updatedAt: string;
}

export interface Ledger {
  readonly enabled: boolean;
  get(rowKey: string): Promise<LedgerEntry | undefined>;
  put(entry: LedgerEntry): Promise<void>;
}

export const noLedger: Ledger = {
  enabled: false,
  get: async () => undefined,
  put: async () => undefined,
};

export function createDynamoLedger(tableName: string, retentionDays: number, client = DynamoDBDocumentClient.from(new DynamoDBClient({}))): Ledger {
  return {
    enabled: true,
    async get(rowKey) {
      // Strongly consistent: a re-upload straight after a run must see that run's writes.
      const { Item } = await client.send(new GetCommand({ TableName: tableName, Key: { rowKey }, ConsistentRead: true }));
      return Item as LedgerEntry | undefined;
    },
    async put(entry) {
      const expiresAt = Math.floor(Date.parse(entry.updatedAt) / 1000) + retentionDays * 86_400;
      await client.send(new PutCommand({ TableName: tableName, Item: { ...entry, expiresAt } }));
    },
  };
}

/** What a re-run should do with a row, given what the ledger last saw. */
export type Plan =
  | { action: 'skip'; entry: LedgerEntry }
  | { action: 'submit'; generation: number }
  | { action: 'conflict'; entry: LedgerEntry };

export function planRow(previous: LedgerEntry | undefined, requestHash?: string): Plan {
  if (!previous) return { action: 'submit', generation: 1 };
  // Same client_token, different details (for example HR moved the dates). A rejected request
  // left no time off behind, so the new details are filed under a new generation. Otherwise a
  // time off may exist under this token, and the importer must not skip the change silently
  // or file a second time off: it reports the row.
  const changed = previous.requestHash !== undefined && requestHash !== undefined && previous.requestHash !== requestHash;
  if (changed && previous.status !== 'REJECTED') return { action: 'conflict', entry: previous };
  if (previous.status === 'APPROVED') return { action: 'skip', entry: previous };
  // A decided rejection is final for that token; a new generation gets a fresh evaluation
  // (for example after the balance was topped up or the overlapping leave was cancelled).
  if (previous.status === 'REJECTED') return { action: 'submit', generation: previous.generation + 1 };
  // PENDING, SUBMITTED or an API error: re-send the same token. If the earlier call did
  // create a time off, the API returns that same TimeOffId rather than a duplicate.
  return { action: 'submit', generation: previous.generation };
}
