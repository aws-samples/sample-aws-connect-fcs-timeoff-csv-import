/**
 * Row-level idempotency.
 *
 * Every CreateTimeOff carries a ClientToken that is stable across re-runs of the same file.
 * For a repeated token the API returns the first request's TimeOffId instead of creating
 * another, but it remembers tokens only for a limited time. Retries within a run and quick
 * re-uploads rely on it; later re-uploads rely on the ledger (ledger.ts).
 *
 * The token is the CSV's client_token when the source system supplies one, otherwise a
 * SHA-256 of the exact request body - instance, resolved user, resolved activity, window,
 * description and RuleFailureAction. Hashing the RESOLVED body (not the raw text) means
 * "jsmith" and "JSmith" are the same request, and any change to what would be sent produces
 * a new token. That matters because the API fails a reused token with a different body
 * (ValidationException).
 *
 * A REJECTED row needs a fresh token to be evaluated again: re-sending the same token would
 * just return the earlier rejection. The ledger tracks a generation per row and the token
 * for generation N > 1 is derived from the base token, so it is still deterministic.
 */
import { createHash } from 'node:crypto';
import type { RuleFailureAction } from './scheduling-client.js';

export interface TokenInput {
  instanceId: string;
  userId: string;
  shiftActivityId: string;
  startAt: number;
  endAt: number;
  description?: string;
  ruleFailureAction: RuleFailureAction;
}

const sha256 = (text: string) => createHash('sha256').update(text).digest('hex');

/** The row's identity: the CSV token, or a hash of the resolved request body. */
export function baseToken(input: TokenInput, csvToken?: string): string {
  if (csvToken) return csvToken;
  return sha256(
    JSON.stringify([input.instanceId, input.userId, input.shiftActivityId, input.startAt, input.endAt, input.description ?? '', input.ruleFailureAction]),
  );
}

/** The token sent for a given attempt generation (1 = first submission). */
export function tokenForGeneration(base: string, generation: number): string {
  return generation <= 1 ? base : sha256(`${base}#generation-${generation}`);
}
