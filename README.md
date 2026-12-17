# Bulk-import approved time off into Amazon Connect FCS from a CSV

> **Important:** This is sample code for demonstration and learning, and it is not intended for production use. It is provided as is, under the [MIT-0 License](LICENSE), without warranty or support. If you plan to use it with real data, we recommend reviewing and testing it first; see [Before you use this in production](#before-you-use-this-in-production).

## Introduction

When you migrate a contact center to Amazon Connect Forecasting, Capacity Planning, and Scheduling (FCS), agents already have approved, future-dated time off in a legacy workforce management tool (WFM) or in the HR system of record.

This project deploys an importer for that backlog. You export the approved absences to a CSV and upload it to Amazon S3. The importer looks up each agent and leave type in the Amazon Connect analytics data lake, files each row with the connect-scheduling `CreateTimeOff` API, and writes a results manifest and an errors file next to the upload. You can upload the same file again safely: rows that were already imported are not created twice.

The import goes one way, from HR or the legacy WFM into FCS. Exporting FCS time off back to HR is out of scope.

## Architecture

![Architecture diagram](./docs/architecture.png)

1. A migration administrator exports approved time off from the HR system or legacy WFM and uploads the CSV to the Amazon S3 bucket under `upload/`.
1. The upload invokes the importer AWS Lambda function (S3 event notification, `upload/*.csv` only). The function streams the file instead of loading it into memory.
1. Once per run, the function runs two Amazon Athena queries, both filtered to the target instance (`instance_id`): `agent_username` to `user_id`, and `shift_activity_name` to `shift_activity_arn`. It keeps the results as in-memory lookup maps.
1. Athena reads the `users` and `shift_activities` tables of the Amazon Connect analytics data lake, through AWS Glue resource links and AWS Lake Formation grants.
1. For each valid row, five at a time, the function calls `CreateTimeOff` (`AUTOMATIC`, `RuleFailureAction`, a stable row `ClientToken`). It then reads the decision and any `ValidationResults` codes with `GetTimeOff`.
1. The function records the outcome of each row it sent to Connect in an Amazon DynamoDB ledger, so a re-upload sends only the rows that still need work.
1. The function writes a results manifest and a run summary to `results/`, and an errors file to `errors/` when any row failed or was rejected.
1. When a run has errors or stops early, Amazon SNS sends the administrator a summary with counts and S3 keys only.

## Prerequisites

- An AWS account with permissions to deploy AWS CloudFormation stacks that create IAM roles, AWS Lambda, Amazon S3, Amazon Athena, Amazon DynamoDB and Amazon SNS resources.
- An Amazon Connect instance with FCS, where the agents are in a staffing group that allows time off. `CreateTimeOff` rejects users without one (`ValidationException` on `UserId`).
- The Amazon Connect analytics data lake shared with this account. The `users` and `shift_activities` tables must be associated, with resource links to them in a Glue database. See [Associate tables for the analytics data lake](https://docs.aws.amazon.com/connect/latest/adminguide/datalake-tables.html).
- A Lake Formation data lake administrator, to run the one-time grants.
- Node.js 22, npm and the AWS CLI v2 in your local environment.

## Installation

You can deploy with the included script (one command) or step by step with AWS CloudFormation, in the console or the CLI. Both use the same template, `infrastructure/timeoff-csv-import.yaml`, and both need the Lambda code built first.

### Step 1: Get the code and build it

```bash
git clone https://github.com/aws-samples/sample-aws-connect-fcs-timeoff-csv-import.git
cd sample-aws-connect-fcs-timeoff-csv-import
npm ci
npm test
```

Find the two values the stack needs:

- `ConnectInstanceId`: the last part of your instance ARN (`arn:aws:connect:<region>:<account>:instance/<ConnectInstanceId>`), shown on the instance page in the Amazon Connect console.
- `DataLakeDatabaseName`: the AWS Glue database in this account that holds the `users` and `shift_activities` resource links. Check it with `aws glue get-table --database-name <db> --name users`.

### Step 2, option A: deploy with the script

```bash
cp deploy.params.example deploy.params   # set ConnectInstanceId and DataLakeDatabaseName
AWS_REGION=us-east-1 npm run deploy
```

The script builds the Lambda bundle and creates a private, encrypted artifact bucket for it (`<stack>-artifacts-<account>-<region>`, reused on later deploys). It reads the `users` resource link to fill in `DataLakeSourceAccountId` and `DataLakeSourceDatabaseName`, then packages the template and deploys the stack `fcs-timeoff-import`. Set `STACK_NAME` to use another name.

In a shared account, review the changes first: `CHANGESET_ONLY=1 npm run deploy` creates the change set without executing it. Review it in the CloudFormation console (**Stacks**, the stack, **Change sets**) and execute it there.

### Step 2, option B: deploy with the CloudFormation console

1. Build the bundle and package the template. Use any private S3 bucket in the same Region for the code. The command uploads `dist/import-csv.zip` to it and writes a template that points at it.

    ```bash
    npm run build
    aws cloudformation package \
      --template-file infrastructure/timeoff-csv-import.yaml \
      --s3-bucket <your-artifact-bucket> \
      --output-template-file dist/packaged.yaml
    ```

1. Find the account and database the data lake resource links point at. You need them for `DataLakeSourceAccountId` and `DataLakeSourceDatabaseName`.

    ```bash
    aws glue get-table --database-name <DataLakeDatabaseName> --name users \
      --query '[Table.TargetTable.CatalogId,Table.TargetTable.DatabaseName]' --output text
    ```

1. Open the [AWS CloudFormation console](https://console.aws.amazon.com/cloudformation/) in the Region of your Connect instance, and choose **Create stack**, **With new resources (standard)**.
1. Choose **Upload a template file**, select `dist/packaged.yaml`, and choose **Next**.
1. Enter a stack name, for example `fcs-timeoff-import`. Fill in the parameters (see [Parameters](#parameters)): `ConnectInstanceId`, `DataLakeDatabaseName`, and the two values from the previous step. Leave the rest at their defaults for a first run, and choose **Next**.
1. On **Configure stack options**, keep the defaults and choose **Next**.
1. On the review page, select **I acknowledge that AWS CloudFormation might create IAM resources**, then choose **Submit**.
1. Wait for `CREATE_COMPLETE` (a few minutes), then open the **Outputs** tab.

To deploy from the CLI instead of the console, run this after the first two steps:

```bash
aws cloudformation deploy \
  --stack-name fcs-timeoff-import \
  --template-file dist/packaged.yaml \
  --capabilities CAPABILITY_IAM \
  --parameter-overrides ConnectInstanceId=<id> DataLakeDatabaseName=<db> \
    DataLakeSourceAccountId=<account> DataLakeSourceDatabaseName=<database>
```

To update the code later, run the build and package commands again. Then in the console choose **Update**, **Replace existing template**, and upload the new `dist/packaged.yaml`.

### Step 3: Grant Lake Formation access

Grant the importer role access to the two tables. A data lake administrator runs this once, after the stack exists.

```bash
STACK_NAME=fcs-timeoff-import DATA_LAKE_DATABASE=<DataLakeDatabaseName> bash scripts/grant-lake-formation.sh
```

For each table this grants `DESCRIBE` on the resource link (a link accepts nothing else) and `SELECT` on its target table. The grants are in a script because CloudFormation can only issue Lake Formation grants when the principal deploying the stack is a data lake administrator. To grant in the Lake Formation console instead, use the `ImporterRoleArn` output as the principal and grant the same two permissions for each table.

### Step 4: Note the outputs

The stack outputs are `ImportBucketName`, `UploadLocation`, `ImporterFunctionName`, `ImporterRoleArn`, `AthenaWorkGroup` and `RuleFailureAction`, plus `LedgerTableName` and `AlertTopicArn` when those are enabled. To get email alerts, subscribe an address to the topic, or set `AlertEmail` and update the stack. Either way, confirm the subscription from the email you receive.

If Athena fails with `StorageDescriptor is null` on a resource link, the role is missing Glue read on the source catalog. Set `DataLakeSourceAccountId` (from `aws glue get-table --database-name <db> --name users --query Table.TargetTable.CatalogId`) and update the stack.

### Parameters

| Parameter | Default | Purpose |
|---|---|---|
| `ConnectInstanceId` | (required) | Target instance |
| `DataLakeDatabaseName` | (required) | Glue database with the `users` and `shift_activities` resource links |
| `DataLakeCatalogName` | `AwsDataCatalog` | Athena catalog |
| `DataLakeSourceAccountId` | empty (the script fills it in) | Catalog id the resource links point at (Glue read for Athena) |
| `DataLakeSourceDatabaseName` | `connect_datalake` | Database of the shared tables in that catalog |
| `AthenaWorkGroupName` | `fcs-timeoff-import` | Workgroup the stack creates (results in `athena-results/`, SSE-S3) |
| `AthenaBytesScannedCutoff` | `1073741824` (1 GB) | Per-query scan limit, a cost guard |
| `RuleFailureAction` | `REJECT` | See [Rule failures](#rule-failures-reject-and-override) |
| `OverrideAcknowledgement` | empty | Must be `OVERRIDE-APPROVES-PAST-FAILED-RULES` when using `OVERRIDE` |
| `Concurrency` | `5` | Rows in flight per run (1 to 20) |
| `PollDecisions` | `true` | Read each decision back with `GetTimeOff` |
| `EnableLedger` | `true` | DynamoDB audit and idempotency ledger (see [Re-runs and idempotency](#re-runs-and-idempotency)) |
| `LedgerRetentionDays` | `400` | Days a ledger item is kept after its last update (DynamoDB TTL) |
| `EnableAlerts` / `AlertEmail` | `true` / empty | SNS summary on errors, Lambda error alarm |
| `FileRetentionDays` | `90` | Lifecycle expiry for uploads, results and errors (personal data) |
| `LogRetentionDays` | `90` | CloudWatch Logs retention for the function |

## Usage

1. Export the approved time off to a CSV that follows the [CSV contract](#csv-contract); [Exporting from an HR or WFM system](#exporting-from-an-hr-or-wfm-system) walks through it. Start with a handful of rows.
1. Upload it to `upload/`.

    ```bash
    BUCKET=<ImportBucketName>
    aws s3 cp my-migration.csv s3://$BUCKET/upload/
    ```

1. A few seconds later, check `results/` and `errors/`, and confirm the time off in the Amazon Connect admin website.

    ```bash
    aws s3 ls s3://$BUCKET/results/ ; aws s3 ls s3://$BUCKET/errors/
    ```

1. Fix the rows in the errors file, and upload it to `upload/` again. The extra columns are ignored, and rows that are already imported are skipped.
1. When the small file looks right, upload the full migration file.

### Output files

Each upload produces files named `<upload name>.<run id>`. The run id is the Lambda request id, so a re-run never overwrites an earlier run's files.

| File | Content |
|---|---|
| `results/<name>.<run>.csv` | One line for every row: `row_number`, the original agent, activity, times and `client_token`, then `time_off_id`, `status` (`APPROVED`, `REJECTED`, `PENDING`, `CANCELLED`, `FAILED`, `SUBMITTED`), `validation_results` (`CODE/SEVERITY;...`) and `note` (`ALREADY_IMPORTED` for rows skipped on a re-run, or the error code) |
| `results/<name>.<run>.summary.json` | Outcome (`COMPLETED`, `COMPLETED_WITH_ERRORS`, `STOPPED`, `FAILED`), counts, lookup sizes, the output file keys, and the row the run stopped before, if it did |
| `errors/<name>.<run>.csv` | Only when a row failed or was rejected: those rows, with the original columns first, then `row_number`, `error_code`, `error_reason`, `validation_results` |

### Example

Uploading this file to `upload/wave-1.csv`:

```csv
agent_username,timeoff_activity_name,start_time,end_time,description,client_token
jsmith,PTO,2027-06-07T09:00:00Z,2027-06-07T17:00:00Z,Migrated PTO,
mgarcia,PTO,2027-06-14T09:00:00Z,2027-06-14T17:00:00Z,Migrated PTO,
akhan,Sick Leave,2027-06-21T09:00:00Z,2027-06-21T17:00:00Z,Planned procedure,
not.a.real.agent,PTO,2027-06-07T09:00:00Z,2027-06-07T17:00:00Z,,
mgarcia,Break,2027-06-15T09:00:00Z,2027-06-15T10:00:00Z,,
```

writes `results/wave-1.<run>.csv`:

```csv
row_number,agent_username,timeoff_activity_name,start_time,end_time,client_token,time_off_id,status,validation_results,note
4,not.a.real.agent,PTO,2027-06-07T09:00:00Z,2027-06-07T17:00:00Z,,,FAILED,,UNKNOWN_USER
5,mgarcia,Break,2027-06-15T09:00:00Z,2027-06-15T10:00:00Z,,,FAILED,,NOT_A_TIME_OFF_ACTIVITY
2,mgarcia,PTO,2027-06-14T09:00:00Z,2027-06-14T17:00:00Z,,11111111-aaaa-...,APPROVED,,
3,akhan,Sick Leave,2027-06-21T09:00:00Z,2027-06-21T17:00:00Z,,22222222-bbbb-...,APPROVED,,
1,jsmith,PTO,2027-06-07T09:00:00Z,2027-06-07T17:00:00Z,,33333333-cccc-...,APPROVED,,
```

and `errors/wave-1.<run>.csv`:

```csv
agent_username,timeoff_activity_name,start_time,end_time,description,client_token,row_number,error_code,error_reason,validation_results
not.a.real.agent,PTO,2027-06-07T09:00:00Z,2027-06-07T17:00:00Z,,,4,UNKNOWN_USER,agent_username does not match any agent_username in the data lake users table.,
mgarcia,Break,2027-06-15T09:00:00Z,2027-06-15T10:00:00Z,,,5,NOT_A_TIME_OFF_ACTIVITY,timeoff_activity_name is not a time off (LEAVE) shift activity.,
```

Rows are filed in parallel, so the results file is in completion order; sort by `row_number` if you need file order. Uploading the same file again gives the same three `time_off_id` values with `note` `ALREADY_IMPORTED`, and creates no new time off. A row that overlaps existing time off is reported as `REJECTED`, with `error_code` and `validation_results` `CONFLICTING_TIME_OFF_REQUEST/ERROR`.

### Error codes

| Code | Meaning |
|---|---|
| `MISSING_FIELD`, `INVALID_TIMESTAMP`, `END_NOT_AFTER_START`, `WINDOW_OUT_OF_RANGE`, `FIELD_TOO_LONG`, `DUPLICATE_ROW` | Row failed validation; not sent |
| `UNKNOWN_USER`, `AMBIGUOUS_USER`, `UNKNOWN_ACTIVITY`, `AMBIGUOUS_ACTIVITY`, `NOT_A_TIME_OFF_ACTIVITY` | Name did not resolve from the data lake; not sent |
| `CONFLICTING_TIME_OFF_REQUEST` | Rejected: overlaps existing time off, overtime or voluntary time off. `OVERRIDE` never waives this. |
| `INSUFFICIENT_USER_TIME_OFF_BALANCE`, `INSUFFICIENT_GROUP_TIME_OFF_ALLOWANCE`, `INSUFFICIENT_STAFFING_GROUP_TIME_OFF_ALLOWANCE` | Rejected by a rule (with `REJECT`) |
| `CLIENT_TOKEN_REUSED` | With the ledger: this `client_token` was imported before with a different agent, activity, times or description. The importer neither skips nor duplicates it. Cancel the earlier time off in Connect if needed and use a new `client_token`. |
| `TIME_OFF_CANCELLED` | This row was imported before and the time off has since been cancelled in Connect. It is not re-created; give the row a new `client_token` to file it again. |
| `ValidationException`, `ResourceNotFoundException`, `ConflictException`, `ServiceQuotaExceededException` | API error; `error_reason` has the `Reason` and fields |
| `ThrottlingException`, `InternalServerException` | Still failing after the retry budget; re-upload to retry |

Some problems stop the whole run, not just one row. The summary then has outcome `FAILED` (or `STOPPED` if rows were already sent) and a `fatalError`, and the SNS alert is sent:

- The header is missing a required column (`CsvHeaderError`). No rows are read.
- The data lake lookups fail, for example because a Lake Formation grant is missing (`AthenaQueryError` with the Athena reason). No rows are sent.
- Connect returns `AccessDeniedException`. The run stops starting new rows. Check the importer role and `ConnectInstanceId`.

## CSV contract

UTF-8, comma-separated, header row required. Header names are case-insensitive. Unknown columns are ignored.

| Column | Required | Notes |
|---|---|---|
| `agent_username` | yes | The agent's Amazon Connect username. Resolved to `user_id` with the data lake `users` table. Matching is case-insensitive. |
| `timeoff_activity_name` | yes | The name of a time off (`LEAVE`) shift activity in FCS, for example `Vacation`. Resolved to `shift_activity_arn` with the data lake `shift_activities` table. |
| `start_time` | yes | ISO 8601 **with a UTC offset**, for example `2027-03-01T00:00:00-05:00` or `2027-03-01T05:00:00Z`. Inclusive. |
| `end_time` | yes | Same format. Exclusive, so a whole day ends at the next midnight. |
| `description` | no | Free text, up to 500 characters, for example `Migrated from legacy WFM`. |
| `client_token` | no | Your own row id (up to 500 characters), for example the HR absence id. If blank, the importer derives one. |

The headers `external_user_key`, `activity`, `start` and `end` are accepted as aliases for the four required columns.

The importer checks these rules before calling the API, so a bad row comes back with a clear reason:

- Timestamps must have an offset. A local time without one is rejected, because the importer cannot know which time zone an export meant. Date-only values are rejected for the same reason: export all-day leave as midnight to midnight in the agent's offset.
- `end_time` must be after `start_time`. `start_time` must be no earlier than one year ago, and `end_time` no later than 24 months ahead (the API's limits).
- The same request twice in one file is reported as `DUPLICATE_ROW`.

If one file has two rows for the same agent with overlapping times, Connect approves whichever it decides first and rejects the other with `CONFLICTING_TIME_OFF_REQUEST`. With concurrency above 1 you can't predict which row that is, so remove overlaps from the source data.

### Exporting from an HR or WFM system

Each row is one continuous absence for one agent: when it starts, when it ends, and which leave type it is. Export only leave that is already approved. Go through these points with whoever runs the HR report:

1. Who. `agent_username` must be the agent's Amazon Connect username, the login shown under **Users** in the Amazon Connect admin website. An employee number or email address works only if your Connect usernames are those. If HR doesn't store the Connect username, add it to the export with a lookup on employee id.
1. Leave type. `timeoff_activity_name` must be the name of a time off shift activity in FCS, for example `Vacation` or `Sick Leave`, in any case. HR leave codes rarely match, so map them in the export (for example `ANNUAL` to `Vacation` and `SICK` to `Sick Leave`). Leave out leave types you don't schedule in FCS.
1. When. Write `start_time` and `end_time` as the date, the letter `T`, the time, and the UTC offset in force on that date in the agent's time zone.
    - A full day runs from midnight to the next midnight: `2027-03-01T00:00:00-05:00` to `2027-03-02T00:00:00-05:00`.
    - Consecutive days can be one row. Monday 1 March to Friday 5 March is `2027-03-01T00:00:00-05:00` to `2027-03-06T00:00:00-05:00`.
    - A partial day uses the actual hours: `2027-04-12T09:00:00-04:00` to `2027-04-12T13:00:00-04:00`.
    - The offset changes with daylight saving time. New York is `-05:00` in winter and `-04:00` in summer, so use the offset for each date. You can also write every time in UTC with `Z`.
1. Optional columns. `description` is sent to Connect with the time off (up to 500 characters). Use the HR absence id as `client_token` when you have one. It stays the same when HR exports the record again, so that absence is never imported twice, and it ties each Connect time off to its HR record. If HR later changes an absence that was already imported, the row is reported as `CLIENT_TOKEN_REUSED` (with the ledger) or `ValidationException` (without it). The importer does not update or cancel existing time off, so cancel the old one in Connect and send the change with a new `client_token`, for example `HR-100231-2`. A rejected absence is the exception: with the ledger, corrected details under the same `client_token` are filed again.

A finished export looks like this:

```csv
agent_username,timeoff_activity_name,start_time,end_time,description,client_token
jsmith,Vacation,2027-03-01T00:00:00-05:00,2027-03-06T00:00:00-05:00,Migrated from HR,HR-100231
jsmith,Vacation,2027-04-12T09:00:00-04:00,2027-04-12T13:00:00-04:00,Half day,HR-100245
mgarcia,Sick Leave,2027-03-15T00:00:00Z,2027-03-16T00:00:00Z,,HR-100302
```

If you prepare the file in Microsoft Excel:

- Excel shows dates in its own format, such as `3/1/2027 0:00`, and saves them that way, which the importer rejects. Format the time columns as **Text** before you paste the values, or use the custom number format `yyyy-mm-dd"T"hh:mm:ss"Z"` for times that are already in UTC.
- Save with **File**, **Save As**, **CSV UTF-8 (Comma delimited)**. The importer handles the byte order mark that Excel adds, and Excel quotes values that contain commas.

`samples/timeoff-import-sample.csv` has 12 rows, 6 valid and 6 deliberately bad. Start with a small file of your own, check `results/` and `errors/`, then upload the rest.

## How it works

### Resolving users and activities from the data lake

`CreateTimeOff` needs a `UserId` and a `ShiftActivityId`. The analytics data lake already holds both mappings:

- [`users`](https://docs.aws.amazon.com/connect/latest/adminguide/data-lake-configuration-data.html#data-lake-users): `agent_username` to `user_id` / `user_arn`
- [`shift_activities`](https://docs.aws.amazon.com/connect/latest/adminguide/data-lake-scheduling.html#data-lake-shift-activities): `shift_activity_name` to `shift_activity_arn`

The importer runs these two queries once per run, in parallel, and keeps the results in memory; there is no query per row. Both are filtered to `ConnectInstanceId`. The `?` is an Athena [execution parameter](https://docs.aws.amazon.com/athena/latest/ug/querying-with-prepared-statements.html), so the instance id is passed separately from the SQL text.

Users:

```sql
SELECT user_id, user_arn, directory_user_id, agent_username
FROM users
WHERE instance_id = ?
```

Shift activities (the latest version of each activity):

```sql
SELECT
  shift_activity_arn
, shift_activity_name
, shift_activity_version
, type
, sub_type
, is_adherence_tracked
, is_paid
, last_updated_timestamp
FROM (
  SELECT *,
    RANK() OVER (PARTITION BY shift_activity_arn ORDER BY shift_activity_version DESC) recency
  FROM shift_activities
  WHERE instance_id = ?
) t
WHERE recency = 1
```

How the results are used:

- A data lake can hold several Connect instances, and both queries return only the rows for `ConnectInstanceId`. As a backstop, the importer also drops any row whose ARN names a different instance.
- If a username maps to two different users, or an activity name to two different time off activities, rows using that name are reported as `AMBIGUOUS_USER` or `AMBIGUOUS_ACTIVITY` instead of being filed against one of them. Duplicate rows for the same id are collapsed.
- Only `LEAVE` activities can be time off. A name that matches only a productive or break activity is reported as `NOT_A_TIME_OFF_ACTIVITY`.

The queries do not filter deleted users (`is_active`) or deleted activities (`is_deleted`). If you recreated an activity with the same name, or reused a username, you will see `AMBIGUOUS_*` errors. You can then add `WHERE is_active = true` / `AND is_deleted = false` to the queries in `src/lib/athena-lookups.ts`.

### Re-runs and idempotency

Every `CreateTimeOff` carries a `ClientToken` that is the same each time the same row is sent. It is your `client_token`, or a SHA-256 of the resolved request (instance, user, activity, window, description, RuleFailureAction). For a repeated token, the API returns the first request's `TimeOffId` instead of creating another time off, so uploading the same file twice creates no duplicates, with or without the ledger.

The ledger is an optional DynamoDB table with one item per row that reached Connect. Its key is the row's identity: your `client_token`, or the SHA-256 above. Each item holds the last status the importer saw, the `time_off_id`, any validation codes, the token generation, a hash of the request details, the source file, the row number and the update time. It holds no names or descriptions. The importer reads the item (strongly consistent) before it sends a row, and writes it after the decision. Rows that fail validation or lookup never reach Connect and are not recorded.

With the ledger (the default), a re-upload sends only the rows that still need work:

| Ledger says | Re-run does |
|---|---|
| Any status except `REJECTED`, but the same `client_token` now has different details | Reports `CLIENT_TOKEN_REUSED`, no API call |
| `APPROVED` | Skips the row (`ALREADY_IMPORTED`), no API call |
| `REJECTED` | Sends it with a new, deterministic token so Connect evaluates it again (for example after you topped up a balance) |
| `PENDING`, `SUBMITTED`, `FAILED`, `CANCELLED` | Sends the same token. If a time off was created, the API returns it instead of creating another, so a cancelled row is reported as `TIME_OFF_CANCELLED` again and is not re-created. |
| No item (new row) | Sends it with generation 1 of its token |

Without the ledger (`EnableLedger=false`), uploads are still duplicate-free because of the `ClientToken`, but every row is sent again. Approved rows return their existing ids, and a rejected row returns the same rejection. To have it evaluated again, give it a new `client_token`, or change the row if it has none. There is also no audit trail beyond the output files, which expire after `FileRetentionDays`. Keep the ledger on for a migration.

The ledger records what the importer saw. If someone cancels an imported time off in Connect, the ledger still says `APPROVED` and a re-run does not re-create it, because the cancellation was someone's decision.

### Rule failures: REJECT and OVERRIDE

GA `CreateTimeOff` takes `RuleFailureAction` = `REJECT | OVERRIDE` (default `REJECT`). The importer always sends `ApprovalType: AUTOMATIC`.

- With `REJECT` (the default), a failed balance or allowance rule rejects the row, and the errors file has the code. Use it for a first pass to find the source records that break your FCS rules.
- With `OVERRIDE`, a failed rule is recorded as a `WARNING` and the row is approved, like *Override time off rules* in the admin website. That fits bulk-loading leave HR has already approved. Overlaps are still rejected.
- If the whole window is in the past, Connect records failed rules as `WARNING` and approves the row, whatever `RuleFailureAction` says.

IAM cannot restrict `RuleFailureAction`: any principal allowed `connect:CreateTimeOff` can send `OVERRIDE`. In this sample the value comes only from the stack parameter, never from the CSV, and a template rule refuses `OVERRIDE` unless `OverrideAcknowledgement` is set. That leaves the question of who can change the stack or the function's environment. Limit `cloudformation:UpdateStack` on this stack and `lambda:UpdateFunctionConfiguration` on the function to migration administrators, and do not reuse the importer role for anything else.

### Scale, limits and cost

- The CSV is streamed. Reading stays a bounded distance ahead of filing, about the parser's 16 KB buffer.
- Five rows are in flight by default. Only `ThrottlingException` and `InternalServerException` are retried, at most 8 attempts and 90 s per call. Without a hint the importer uses capped exponential backoff with full jitter. With `RetryAfterSeconds` it waits at least the hint (capped at 20 s) plus up to 20% jitter, so rows throttled together do not retry together. A throttle on any row also holds back new calls from every row until the hinted time, so the whole run slows down together. Athena status polling uses capped exponential delays with jitter. If you see sustained throttling, lower `Concurrency`.
- Lambda runs for at most 15 minutes. The importer stops starting new rows when about 2 minutes 15 seconds remain (the 90 s retry budget, 15 s of decision polling and a 30 s margin), then writes its files with outcome `STOPPED` and the row it stopped before. Upload the same file again to continue. With the ledger, finished rows are skipped. For very large migrations, split the file (for example 2,000 to 5,000 rows each).
- Each upload runs its own importer, and their API calls add up, so upload large files one at a time.
- Each run costs two small Athena queries (dimension tables, scan capped at 1 GB) and one Lambda invocation, plus on-demand DynamoDB and S3 requests per row.

## Repository contents

| Path | What it is |
|---|---|
| `infrastructure/timeoff-csv-import.yaml` | CloudFormation template: bucket, importer Lambda, IAM role, Athena workgroup, optional DynamoDB ledger and SNS topic |
| `src/handlers/import-csv.ts` | Lambda entry point (S3 event to one import run) |
| `src/lib/importer.ts` | The run: lookups, bounded pool, per-row outcome, output files |
| `src/lib/scheduling-client.ts` | `CreateTimeOff` / `GetTimeOff` with the official SDK (SigV4), bounded decision polling |
| `src/lib/retry.ts` | Bounded retry (jittered `RetryAfterSeconds`, full-jitter backoff, wall-clock budget) and the run-wide throttle pause |
| `src/lib/athena-lookups.ts` | The two data lake queries (filtered to the instance by parameter), run once per run, and the in-memory maps |
| `src/lib/csv.ts` | Streaming parse, row validation, ISO 8601 to epoch, CSV writer |
| `src/lib/client-token.ts`, `src/lib/ledger.ts` | Row idempotency and the optional ledger |
| `scripts/deploy.sh`, `scripts/grant-lake-formation.sh` | One-command deploy; one-time Lake Formation grants |
| `docs/architecture.png` | Architecture diagram (draw.io diagram embedded; open the PNG in draw.io to edit) |
| `samples/timeoff-import-sample.csv` | 12 rows: 6 valid, 6 deliberately bad |
| `test/` | Deterministic tests against fakes and mocked SDK clients |

## API notes

This sample follows the [CreateTimeOff API reference](https://docs.aws.amazon.com/connect/latest/APIReference/API_connect-scheduling_CreateTimeOff.html) and `@aws-sdk/client-connectscheduling`:

- `RuleFailureAction` is `REJECT | OVERRIDE`. There is no `OnRuleFailure: WARN`.
- The read operation is `GetTimeOff`; there is no `DescribeTimeOff`. `CreateTimeOff` returns only `TimeOffId`, so the decision and `ValidationResults[].Code` come from `GetTimeOff`.
- `StartAt` / `EndAt` are timestamps, stored to the millisecond. `StartAt` is inclusive and no earlier than one year ago. `EndAt` is exclusive, after `StartAt`, and no later than 24 months ahead.
- `ValidationResults` codes: `CONFLICTING_TIME_OFF_REQUEST`, `INSUFFICIENT_USER_TIME_OFF_BALANCE`, `INSUFFICIENT_GROUP_TIME_OFF_ALLOWANCE`, `INSUFFICIENT_STAFFING_GROUP_TIME_OFF_ALLOWANCE`; severity `ERROR` or `WARNING`.
- Reusing a `ClientToken` with a different body fails with `ValidationException`. `ClientToken` and `Description` are 1 to 500 characters.
- `ThrottlingException` and `InternalServerException` carry `RetryAfterSeconds`.

## Test

```bash
npm run typecheck
npm test
npm run test:coverage
npm run lint:cfn
```

All tests are deterministic and offline: an in-memory `FakeScheduling` models ClientToken idempotency, PENDING-then-decided reads, overlaps, REJECT/OVERRIDE and past-window rule handling. A fake clock advances only when the code sleeps, so retry and poll timing is asserted exactly. The AWS SDK clients are mocked with `aws-sdk-client-mock`. The acceptance tests are in `test/importer.test.ts`, and `test/readme.test.ts` checks that the CSV examples in this README are accepted as written.

## Clean up

```bash
aws cloudformation delete-stack --stack-name fcs-timeoff-import
```

The stack keeps the import bucket and the ledger table because they hold the audit trail. When you no longer need them, empty and delete the bucket (all object versions). Then turn off deletion protection on the table and delete it. Also delete the artifact bucket created by the deploy script, and revoke the Lake Formation grants.

## Security

- Bucket: all four Block Public Access settings on, `BucketOwnerEnforced`, SSE-S3 default encryption, versioning, and a bucket policy that denies non-TLS and TLS below 1.2. Lifecycle rules expire files after `FileRetentionDays`, Athena results after 7 days, and old object versions 7 days after they are replaced. The S3 notification fires only for `upload/*.csv`, and the function re-checks the bucket and prefix. Reads and writes pass `ExpectedBucketOwner`.
- IAM role (least privilege): `s3:GetObject` on `upload/*`, `s3:PutObject` on `results/*`, `errors/*` and `athena-results/*` of this bucket only. Athena actions on the stack's workgroup only. Glue read on the data lake database and on the shared tables' source database. `lakeformation:GetDataAccess`, which has no resource scoping; Lake Formation grants decide what can be read. `connect:CreateTimeOff` (plus `connect:GetTimeOff` when polling) on this instance's agents only. Ledger `GetItem`/`PutItem` and `sns:Publish` on this stack's resources only. No approve, reject, cancel or balance actions.
- Queries: the instance id reaches Athena only as an execution parameter, after the template (`AllowedPattern`) and the function both check it is a UUID. No CSV value is ever used in SQL.
- Auth: AWS SigV4 with the Lambda role. The code and template contain no secrets, API keys or credentials.
- Personal data: time off files are personal data (and leave types can reveal health information). Logs contain row numbers, counts and codes, never usernames, descriptions or dates. SNS alerts contain counts and S3 keys only. The ledger stores ids and statuses, not names. Output CSVs defuse spreadsheet formulas.

To report a security issue, see [CONTRIBUTING](CONTRIBUTING.md#security-issue-notifications).

### Before you use this in production

If you use this sample for a real migration, test it in a non-production environment, and adapt it to your own security, privacy, compliance and operational requirements.

## License

This project is licensed under the MIT-0 License. See the [LICENSE](LICENSE) file.
