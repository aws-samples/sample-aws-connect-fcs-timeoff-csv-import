/**
 * Output files: results manifest, errors file, and a JSON run summary, written next to the
 * upload under results/ and errors/.
 *
 * Writers stream to S3 (multipart upload under the hood) so a large migration produces a
 * large manifest without holding it in memory. The errors file is opened lazily: a clean run
 * leaves errors/ empty, which is the simplest possible "all good" signal for an operator.
 *
 * The errors file starts with the original CSV columns (and the ORIGINAL client_token, blank
 * if it was blank), so it can be fixed in a spreadsheet and uploaded again to upload/ as the
 * work list for the next pass. The extra columns are ignored by the parser.
 */
import { S3Client } from '@aws-sdk/client-s3';
import { Upload } from '@aws-sdk/lib-storage';
import { PassThrough } from 'node:stream';
import { csvLine } from './csv.js';

export const RESULTS_HEADER = ['row_number', 'agent_username', 'timeoff_activity_name', 'start_time', 'end_time', 'client_token', 'time_off_id', 'status', 'validation_results', 'note'];
export const ERRORS_HEADER = ['agent_username', 'timeoff_activity_name', 'start_time', 'end_time', 'description', 'client_token', 'row_number', 'error_code', 'error_reason', 'validation_results'];

export interface LineWriter {
  write(line: string): void;
  close(): Promise<void>;
}

/** Opens a writer for an S3 key in the import bucket. Tests use an in-memory version. */
export interface ReportStore {
  open(key: string, contentType: string): LineWriter;
  putObject(key: string, body: string, contentType: string): Promise<void>;
}

export function createS3ReportStore(bucket: string, expectedOwner: string, client = new S3Client({})): ReportStore {
  return {
    open(key, contentType) {
      const body = new PassThrough();
      // The bucket's default encryption (SSE) applies; BucketOwnerEnforced means no ACLs.
      const upload = new Upload({ client, params: { Bucket: bucket, Key: key, Body: body, ContentType: contentType, ExpectedBucketOwner: expectedOwner } });
      const done = upload.done();
      // Observe a failure now so it is not an unhandled rejection; close() still rethrows it.
      done.catch(() => undefined);
      return {
        write: (line) => {
          body.write(line);
        },
        close: async () => {
          body.end();
          await done;
        },
      };
    },
    async putObject(key, text, contentType) {
      const upload = new Upload({ client, params: { Bucket: bucket, Key: key, Body: text, ContentType: contentType, ExpectedBucketOwner: expectedOwner } });
      await upload.done();
    },
  };
}

/** A CSV file whose header is written on first use; `close` is a no-op if never used. */
export class LazyCsv {
  private writer: LineWriter | undefined;
  rows = 0;
  constructor(
    private readonly store: ReportStore,
    readonly key: string,
    private readonly header: string[],
  ) {}
  write(values: (string | number | undefined)[]): void {
    if (!this.writer) {
      this.writer = this.store.open(this.key, 'text/csv');
      this.writer.write(csvLine(this.header));
    }
    this.writer.write(csvLine(values));
    this.rows++;
  }
  get opened(): boolean {
    return this.writer !== undefined;
  }
  async close(): Promise<void> {
    await this.writer?.close();
  }
}
