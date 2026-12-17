/**
 * Optional failure alert. Publishes a short summary to SNS when a run has errors or stops
 * early. The message carries counts and S3 keys only - never names, usernames or dates from
 * the CSV - because SNS subscriptions (email, chat) are outside the bucket's access control.
 */
import { PublishCommand, SNSClient } from '@aws-sdk/client-sns';
import type { RunSummary } from './importer.js';

export interface Notifier {
  notify(summary: RunSummary): Promise<void>;
}

export const noNotifier: Notifier = { notify: async () => undefined };

export function createSnsNotifier(topicArn: string, client = new SNSClient({})): Notifier {
  return {
    async notify(summary) {
      const c = summary.counts;
      const lines = [
        `Time off CSV import ${summary.outcome}: ${summary.source}`,
        `Rows read ${c.rows}; approved ${c.approved}; already imported ${c.skipped}; pending ${c.pending}; rejected ${c.rejected}; failed ${c.failed}.`,
        summary.stoppedAtRow ? `Stopped before row ${summary.stoppedAtRow}: ${summary.stopReason}. Upload the same file again to continue.` : '',
        summary.fatalError ? `Run failed: ${summary.fatalError}` : '',
        summary.errorsKey ? `Errors file: ${summary.errorsKey}` : '',
        `Summary: ${summary.summaryKey}`,
      ].filter(Boolean);
      await client.send(
        new PublishCommand({ TopicArn: topicArn, Subject: `Time off import ${summary.outcome}`.slice(0, 100), Message: lines.join('\n') }),
      );
    },
  };
}
