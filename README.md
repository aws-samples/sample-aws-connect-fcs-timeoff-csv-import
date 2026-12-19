# Bulk-import approved time off into Connect FCS from a CSV

> **Important:** This is sample code for demonstration and learning, and it is not intended for production use. It is provided as is, under the [MIT-0 License](LICENSE), without warranty or support. If you plan to use it with real data, we recommend reviewing and testing it first; see [Before you use this in production](#before-you-use-this-in-production).

## Introduction

When you migrate a contact center to Amazon Connect Forecasting, Capacity Planning, and Scheduling (FCS), agents already have approved, future-dated time off in a legacy workforce management (WFM) tool or the HR system.

This project deploys an importer for that backlog. You export the approved absences to a CSV and upload it to Amazon S3. The importer looks up each agent and leave type in the Amazon Connect analytics data lake, files each row with the `CreateTimeOff` API, and writes a results file and an errors file next to the upload. You can upload the same file again: rows that were already imported are skipped, not created twice.

The import goes one way, from HR or the legacy WFM into FCS.

## Architecture

![Architecture diagram](./docs/architecture.png)

1. A migration administrator exports approved time off and uploads the CSV to the S3 bucket under `upload/`.
1. The upload invokes the importer AWS Lambda function, which streams the file.
1. Once per run, the function runs two Amazon Athena queries, filtered to the target instance, to map `agent_username` to `user_id` and `shift_activity_name` to `shift_activity_arn`.
1. Athena reads the `users` and `shift_activities` tables of the Amazon Connect analytics data lake, through AWS Glue resource links and AWS Lake Formation grants.
1. For each valid row, the function calls `CreateTimeOff` (`AUTOMATIC` approval, a stable `ClientToken`), at most 2 calls a second. Connect decides each request in the background, so about 90 seconds later the function reads the decision with `GetTimeOff`, while it keeps filing the next rows.
1. The function records each row's outcome in an Amazon DynamoDB ledger, so a re-upload sends only the rows that still need work.
1. The function writes a results file and a run summary to `results/`, and an errors file to `errors/` when any row failed or was rejected.
1. When a run has errors or stops early, Amazon SNS sends the administrator a summary.

## Prerequisites

- An AWS account with permissions to deploy CloudFormation stacks that create IAM, Lambda, S3, Athena, DynamoDB and SNS resources.
- An Amazon Connect instance with FCS, where the agents are in a staffing group that allows time off. `CreateTimeOff` rejects other users (`ValidationException` on `UserId`).
- The Amazon Connect analytics data lake shared with this account, with the `users` and `shift_activities` tables associated and resource links to them in a Glue database. See [Associate tables for the analytics data lake](https://docs.aws.amazon.com/connect/latest/adminguide/datalake-tables.html).
- A Lake Formation data lake administrator, for the one-time grants.
- Node.js 22, npm and the AWS CLI v2.

## Installation

### Step 1: Build

```bash
git clone https://github.com/aws-samples/sample-aws-connect-fcs-timeoff-csv-import.git
cd sample-aws-connect-fcs-timeoff-csv-import
npm ci
npm test
```

You need two values:

- `ConnectInstanceId`: the last part of your instance ARN, shown on the instance page in the Amazon Connect console.
- `DataLakeDatabaseName`: the Glue database in this account with the `users` and `shift_activities` resource links.

### Step 2: Deploy

**With the script:**

```bash
cp deploy.params.example deploy.params   # set ConnectInstanceId and DataLakeDatabaseName
AWS_REGION=us-east-1 npm run deploy
```

The script builds the Lambda bundle, uploads it to a private artifact bucket it creates, fills in `DataLakeSourceAccountId` and `DataLakeSourceDatabaseName` from the `users` resource link, and deploys the stack `fcs-timeoff-import` (set `STACK_NAME` to change it). To review the change set before it runs, use `CHANGESET_ONLY=1 npm run deploy` and execute it in the CloudFormation console.

**With the CloudFormation console:**

1. Build and package the template, using any private S3 bucket in the same Region for the code:

    ```bash
    npm run build
    aws cloudformation package --template-file infrastructure/timeoff-csv-import.yaml \
      --s3-bucket <your-artifact-bucket> --output-template-file dist/packaged.yaml
    ```

1. Find the account and database the resource links point at, for `DataLakeSourceAccountId` and `DataLakeSourceDatabaseName`:

    ```bash
    aws glue get-table --database-name <DataLakeDatabaseName> --name users \
      --query '[Table.TargetTable.CatalogId,Table.TargetTable.DatabaseName]' --output text
    ```

1. In the [CloudFormation console](https://console.aws.amazon.com/cloudformation/), in the Region of your instance, choose **Create stack**, **With new resources (standard)**, and upload `dist/packaged.yaml`.
1. Enter a stack name, fill in `ConnectInstanceId`, `DataLakeDatabaseName` and the two values from the previous step, and leave the other [parameters](#parameters) at their defaults.
1. Acknowledge that CloudFormation might create IAM resources, choose **Submit**, and wait for `CREATE_COMPLETE`.

To update the code later, build and package again, then update the stack with the new `dist/packaged.yaml`.

### Step 3: Grant Lake Formation access

A data lake administrator runs this once, after the stack exists:

```bash
STACK_NAME=fcs-timeoff-import DATA_LAKE_DATABASE=<DataLakeDatabaseName> bash scripts/grant-lake-formation.sh
```

It grants the importer role `DESCRIBE` on each resource link and `SELECT` on its target table. To do it in the Lake Formation console instead, grant the same permissions to the `ImporterRoleArn` stack output.

To get email alerts, set `AlertEmail` or subscribe an address to the `AlertTopicArn` output, and confirm the subscription.

If Athena fails with `StorageDescriptor is null`, the role can't read the source catalog: set `DataLakeSourceAccountId` and update the stack.

### Parameters

| Parameter | Default | Purpose |
|---|---|---|
| `ConnectInstanceId` | (required) | Target instance |
| `DataLakeDatabaseName` | (required) | Glue database with the resource links |
| `DataLakeCatalogName` | `AwsDataCatalog` | Athena catalog |
| `DataLakeSourceAccountId` | empty | Catalog the resource links point at (the script fills it in) |
| `DataLakeSourceDatabaseName` | `connect_datalake` | Database of the shared tables in that catalog |
| `AthenaWorkGroupName` | `fcs-timeoff-import` | Workgroup the stack creates |
| `AthenaBytesScannedCutoff` | 1 GB | Per-query scan limit |
| `RuleFailureAction` | `REJECT` | See [REJECT and OVERRIDE](#reject-and-override) |
| `OverrideAcknowledgement` | empty | Must be `OVERRIDE-APPROVES-PAST-FAILED-RULES` to use `OVERRIDE` |
| `Concurrency` | `5` | Rows in flight (1 to 20) |
| `ApiRequestsPerSecond` | `2` | Most `CreateTimeOff`, and most `GetTimeOff`, calls a second |
| `PollDecisions` | `true` | Read each decision with `GetTimeOff` |
| `DecisionReadDelaySeconds` | `90` | Wait after each create before reading its decision (0 to 300) |
| `EnableLedger` | `true` | DynamoDB ledger for re-runs and audit |
| `LedgerRetentionDays` | `400` | Days a ledger item is kept after its last update |
| `EnableAlerts` / `AlertEmail` | `true` / empty | SNS summary on errors, and a Lambda error alarm |
| `FileRetentionDays` | `90` | Days uploads, results and errors are kept |
| `LogRetentionDays` | `90` | CloudWatch Logs retention |

## Usage

1. Export the approved time off to a CSV in the [CSV format](#csv-format). Start with a handful of rows.
1. Upload it to `upload/`:

    ```bash
    aws s3 cp my-migration.csv s3://<ImportBucketName>/upload/
    ```

1. Check `results/` and `errors/`, and confirm the time off in the Amazon Connect admin website.
1. Fix the rows in the errors file and upload it again. Its extra columns are ignored, and rows already imported are skipped.
1. Upload the rest of the migration in files of at most 500 rows, one at a time. Wait for each file's summary in `results/` before you upload the next.

### Output files

Each upload produces files named `<upload name>.<run id>`, so a re-run never overwrites earlier files.

| File | Content |
|---|---|
| `results/<name>.<run>.csv` | Every row: `row_number`, the original agent, activity, times and `client_token`, then `time_off_id`, `status`, `validation_results` and `note` |
| `results/<name>.<run>.summary.json` | Outcome (`COMPLETED`, `COMPLETED_WITH_ERRORS`, `STOPPED`, `FAILED`), counts, and the row the run stopped before, if it did |
| `errors/<name>.<run>.csv` | Failed and rejected rows: the original columns, then `row_number`, `error_code`, `error_reason` and `validation_results` |

`status` is `APPROVED`, `REJECTED`, `PENDING`, `CANCELLED`, `FAILED` or `SUBMITTED`. `note` is `ALREADY_IMPORTED` for a row skipped on a re-run, `STILL_PENDING` or `DECISION_NOT_READ` when Connect had not decided yet (upload the file again later to read the decision), or the error code.

For example, this upload:

```csv
agent_username,timeoff_activity_name,start_time,end_time,description,client_token
jsmith,PTO,2027-06-07T09:00:00Z,2027-06-07T17:00:00Z,Migrated PTO,
mgarcia,PTO,2027-06-14T09:00:00Z,2027-06-14T17:00:00Z,Migrated PTO,
akhan,Sick Leave,2027-06-21T09:00:00Z,2027-06-21T17:00:00Z,Planned procedure,
not.a.real.agent,PTO,2027-06-07T09:00:00Z,2027-06-07T17:00:00Z,,
mgarcia,Break,2027-06-15T09:00:00Z,2027-06-15T10:00:00Z,,
```

gives these results, in completion order (sort by `row_number` for file order):

```csv
row_number,agent_username,timeoff_activity_name,start_time,end_time,client_token,time_off_id,status,validation_results,note
4,not.a.real.agent,PTO,2027-06-07T09:00:00Z,2027-06-07T17:00:00Z,,,FAILED,,UNKNOWN_USER
5,mgarcia,Break,2027-06-15T09:00:00Z,2027-06-15T10:00:00Z,,,FAILED,,NOT_A_TIME_OFF_ACTIVITY
2,mgarcia,PTO,2027-06-14T09:00:00Z,2027-06-14T17:00:00Z,,11111111-aaaa-...,APPROVED,,
3,akhan,Sick Leave,2027-06-21T09:00:00Z,2027-06-21T17:00:00Z,,22222222-bbbb-...,APPROVED,,
1,jsmith,PTO,2027-06-07T09:00:00Z,2027-06-07T17:00:00Z,,33333333-cccc-...,APPROVED,,
```

and the two failed rows in `errors/`. Uploading the same file again returns the same three `time_off_id` values with `ALREADY_IMPORTED`.

### Error codes

| Code | Meaning |
|---|---|
| `MISSING_FIELD`, `INVALID_TIMESTAMP`, `END_NOT_AFTER_START`, `WINDOW_OUT_OF_RANGE`, `FIELD_TOO_LONG`, `DUPLICATE_ROW` | Row failed validation; not sent |
| `UNKNOWN_USER`, `AMBIGUOUS_USER`, `UNKNOWN_ACTIVITY`, `AMBIGUOUS_ACTIVITY`, `NOT_A_TIME_OFF_ACTIVITY` | Name did not resolve in the data lake; not sent |
| `CONFLICTING_TIME_OFF_REQUEST` | Rejected: overlaps existing time off, overtime or voluntary time off. `OVERRIDE` never waives this. |
| `INSUFFICIENT_USER_TIME_OFF_BALANCE`, `INSUFFICIENT_GROUP_TIME_OFF_ALLOWANCE`, `INSUFFICIENT_STAFFING_GROUP_TIME_OFF_ALLOWANCE` | Rejected by a rule (with `REJECT`) |
| `CLIENT_TOKEN_REUSED` | This `client_token` was imported before with different details. Cancel the earlier time off in Connect if needed, and use a new `client_token`. |
| `TIME_OFF_CANCELLED` | Imported before, then cancelled in Connect. Not re-created; use a new `client_token` to file it again. |
| `ValidationException`, `ResourceNotFoundException`, `ConflictException`, `ServiceQuotaExceededException` | API error; `error_reason` has the details |
| `ThrottlingException`, `InternalServerException` | Still failing after retries; upload again to retry |

A missing header column (`CsvHeaderError`), failed data lake lookups (`AthenaQueryError`, often a missing Lake Formation grant) or `AccessDeniedException` from Connect stop the whole run. The summary then has outcome `FAILED` or `STOPPED` and a `fatalError`.

## CSV format

UTF-8, comma-separated, with a header row. Header names are case-insensitive, and unknown columns are ignored.

| Column | Required | Notes |
|---|---|---|
| `agent_username` | yes | The agent's Amazon Connect username (case-insensitive) |
| `timeoff_activity_name` | yes | The name of a time off shift activity in FCS, for example `Vacation` |
| `start_time` | yes | ISO 8601 with a UTC offset, for example `2027-03-01T00:00:00-05:00`. Inclusive. |
| `end_time` | yes | Same format. Exclusive, so a whole day ends at the next midnight. |
| `description` | no | Up to 500 characters |
| `client_token` | no | Your own id for the row, for example the HR absence id (up to 500 characters). If blank, the importer derives one. |

Times without an offset, and dates without a time, are rejected, because the importer cannot know which time zone was meant. `start_time` can be at most one year ago and `end_time` at most 24 months ahead. Remove overlapping rows for the same agent from the source: Connect approves whichever it decides first and rejects the other.

### Exporting from an HR or WFM system

Each row is one continuous, already-approved absence for one agent. With whoever runs the HR report, check:

1. **Who.** `agent_username` must be the login shown under **Users** in the Amazon Connect admin website. If HR doesn't store it, add it with a lookup on employee id.
1. **Leave type.** Map HR leave codes to FCS time off activity names, for example `ANNUAL` to `Vacation`. Leave out types you don't schedule in FCS.
1. **When.** Use the UTC offset in force on each date in the agent's time zone (New York is `-05:00` in winter and `-04:00` in summer), or write every time in UTC with `Z`. A full day runs midnight to midnight; consecutive days can be one row; a partial day uses the actual hours.
1. **`client_token`.** Use the HR absence id when you have one. It stays the same when HR exports the record again, so it is never imported twice. The importer doesn't update or cancel time off: if HR changes an imported absence, cancel it in Connect and send the change with a new `client_token`, for example `HR-100231-2`. A rejected absence can be corrected and sent again under the same `client_token`.

A finished export, with a five-day vacation, a half day and a day in UTC:

```csv
agent_username,timeoff_activity_name,start_time,end_time,description,client_token
jsmith,Vacation,2027-03-01T00:00:00-05:00,2027-03-06T00:00:00-05:00,Migrated from HR,HR-100231
jsmith,Vacation,2027-04-12T09:00:00-04:00,2027-04-12T13:00:00-04:00,Half day,HR-100245
mgarcia,Sick Leave,2027-03-15T00:00:00Z,2027-03-16T00:00:00Z,,HR-100302
```

In Microsoft Excel, format the time columns as **Text** before pasting (Excel's own date format, such as `3/1/2027 0:00`, is rejected), and save as **CSV UTF-8 (Comma delimited)**.

`samples/timeoff-import-sample.csv` has 12 rows, 6 valid and 6 deliberately bad.

## How it works

### Lookups

The two Athena queries in `src/lib/athena-lookups.ts` run once per run and are kept in memory. They return only rows for `ConnectInstanceId`, passed as an [execution parameter](https://docs.aws.amazon.com/athena/latest/ug/querying-with-prepared-statements.html), not in the SQL text. A name that maps to two users or two time off activities is reported as `AMBIGUOUS_*` rather than guessed, and a name that matches only a productive or break activity as `NOT_A_TIME_OFF_ACTIVITY`. The queries don't filter deleted users or activities; if a reused name causes `AMBIGUOUS_*` errors, add `is_active` / `is_deleted` filters.

### Re-runs and the ledger

Every `CreateTimeOff` carries a `ClientToken` that is the same each time the same row is sent: your `client_token`, or a SHA-256 of the resolved request. For a repeated token the API returns the original `TimeOffId`, but it remembers tokens only for a limited time. The ledger protects re-uploads after that.

The ledger has one DynamoDB item per row that reached Connect, holding its status, `time_off_id`, codes and a hash of the request. The importer records the id as soon as `CreateTimeOff` succeeds. On a re-upload:

| Ledger says | Re-run does |
|---|---|
| Same `client_token`, different details (unless `REJECTED`) | `CLIENT_TOKEN_REUSED`, no API call |
| `APPROVED` | Skips the row (`ALREADY_IMPORTED`) |
| `REJECTED` | Sends it with a new token, so Connect evaluates it again |
| `PENDING`, `SUBMITTED` or `CANCELLED`, with a `time_off_id` | Reads the decision by id, without creating again |
| `FAILED`, or no item | Sends it |

Without the ledger, every row is sent again. Once the API has forgotten the token, a re-sent row is normally rejected as `CONFLICTING_TIME_OFF_REQUEST` and the link to the original `time_off_id` is lost, so keep the ledger on for a migration. The ledger records what the importer saw: time off cancelled later in Connect is not re-created.

### REJECT and OVERRIDE

The importer always sends `ApprovalType: AUTOMATIC`. With `RuleFailureAction` `REJECT` (the default), a failed balance or allowance rule rejects the row; use it first to find source records that break your FCS rules. With `OVERRIDE`, failed rules are recorded as `WARNING` and the row is approved, like *Override time off rules* in the admin website. Overlaps are always rejected. For windows entirely in the past, Connect approves with warnings either way.

IAM can't restrict `RuleFailureAction`, so the value comes only from the stack parameter, never the CSV, and `OVERRIDE` requires `OverrideAcknowledgement`. Limit who can update this stack and the function's configuration, and don't reuse the importer role.

### Scale and timing

- `CreateTimeOff` and `GetTimeOff` each have an account quota of 2 requests a second, shared with every other caller in the account. The importer stays under it from the first call: about 2 creates a second. Concurrent uploads share the quota, so upload one file at a time.
- Connect decides `AUTOMATIC` requests in the background. The importer reads each decision `DecisionReadDelaySeconds` after its create, and reads rows still `PENDING` once more after the last create. Decisions usually take seconds, but under sustained load they can take minutes. A row still undecided at the end of the run is reported `PENDING` with its `time_off_id`; upload the file again later to read it.
- Throttling and internal errors are retried with jittered backoff, honoring `RetryAfterSeconds`. If a decision can't be read, the row keeps its `time_off_id` (`DECISION_NOT_READ`) instead of being reported `FAILED`.
- Lambda runs for at most 15 minutes. The importer stops starting rows with about 3.5 minutes left and starts no read in the last 30 seconds, so it always writes its files. A run that stops early ends `STOPPED`; upload the same file again to continue. A 1,000-row file finished in one run in the live test; files of up to 500 rows take about 4 minutes of creates and leave Connect time to decide within the run.
- Each run costs two small Athena queries and one Lambda invocation, plus DynamoDB and S3 requests per row.

### Extending to larger files

For much larger files, for example 10,000 rows, you can use this sample with an AWS Step Functions [Distributed Map](https://docs.aws.amazon.com/step-functions/latest/dg/state-map-distributed.html): read the CSV with its CSV item reader, batch rows with `ItemBatcher` (for example 500 a batch), and run each batch with a Lambda function that calls `runImport` (`src/lib/importer.ts`), keeping the ledger. Set `MaxConcurrency` to 1, because the 2-a-second quotas set the pace: 10,000 rows take about 1.5 hours either way. Combine the batch results with `ResultWriter`. Instead of reading decisions with `GetTimeOff`, you could also consume the time off state-change events that Amazon Connect publishes, filtered to imported `TimeOffId` values, allowing for duplicate and out-of-order events.

## Repository contents

| Path | What it is |
|---|---|
| `infrastructure/timeoff-csv-import.yaml` | CloudFormation template |
| `src/handlers/import-csv.ts` | Lambda entry point |
| `src/lib/importer.ts` | One import run: lookups, filing, decision reads, output files |
| `src/lib/scheduling-client.ts`, `rate-limiter.ts`, `retry.ts` | `CreateTimeOff` / `GetTimeOff` calls, rate limits and retries |
| `src/lib/athena-lookups.ts` | The two data lake queries |
| `src/lib/csv.ts`, `client-token.ts`, `ledger.ts` | CSV parsing and validation, row tokens, the ledger |
| `scripts/` | Deploy script and Lake Formation grants |
| `docs/architecture.png` | Architecture diagram (editable in draw.io) |
| `samples/timeoff-import-sample.csv` | Sample input |
| `test/` | Offline tests against fakes and mocked SDK clients |

## Test

```bash
npm run typecheck && npm test && npm run lint:cfn
```

The unit tests run offline, with a fake clock and an in-memory model of the scheduling API, so retry, rate-limit and read timing is checked exactly. `test/readme.test.ts` checks that the CSV examples in this README are accepted as written.

### Tested on a live instance

The importer was also run, with the default parameters, against an Amazon Connect instance with FCS: 10 agents, and fresh 1,000-row files of 15-minute PTO requests on dates with no other time off.

| | Result |
|---|---|
| 1,000-row file | One run, `COMPLETED` in 14 minutes 30 seconds |

Your times depend on your instance and on other callers using the same quotas, so time a file of your own before you plan a migration.

## Clean up

```bash
aws cloudformation delete-stack --stack-name fcs-timeoff-import
```

The stack keeps the import bucket and the ledger table as the audit trail. When you no longer need them, empty and delete the bucket (all object versions), turn off deletion protection on the table and delete it. Also delete the deploy script's artifact bucket, and revoke the Lake Formation grants.

## Security

- The bucket blocks all public access, enforces bucket-owner ownership, TLS 1.2 or later and default encryption, keeps versions, and expires files after `FileRetentionDays`. Only `upload/*.csv` triggers the function.
- The importer role is least privilege: read `upload/`, write `results/`, `errors/` and Athena results in this bucket; this stack's workgroup, ledger and topic; Glue read on the data lake databases; and only `connect:CreateTimeOff` and `connect:GetTimeOff` on this instance's agents.
- The instance id reaches Athena only as a validated execution parameter, and no CSV value is used in SQL.
- Calls are signed with AWS SigV4 using the Lambda role. The code and template contain no secrets.

To report a security issue, see [CONTRIBUTING](CONTRIBUTING.md#security-issue-notifications).

### Before you use this in production

If you use this sample for a real migration, test it in a non-production environment, and adapt it to your own security, privacy, compliance and operational requirements.

## License

This project is licensed under the MIT-0 License. See the [LICENSE](LICENSE) file.
