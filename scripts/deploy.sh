#!/usr/bin/env bash
# One command: build the Lambda bundle, upload it, and deploy the stack.
#
#   STACK_NAME=fcs-timeoff-import PARAMS_FILE=deploy.params npm run deploy
#   CHANGESET_ONLY=1 npm run deploy     # create the change set, review it, execute it yourself
#
# PARAMS_FILE holds one Key=Value per line (see deploy.params.example). ARTIFACT_BUCKET is
# optional: without it a private, encrypted bucket named <stack>-artifacts-<account>-<region>
# is created once and reused. It holds only the packaged code.
set -euo pipefail

STACK_NAME="${STACK_NAME:-fcs-timeoff-import}"
PARAMS_FILE="${PARAMS_FILE:-deploy.params}"
TEMPLATE="infrastructure/timeoff-csv-import.yaml"
REGION="${AWS_REGION:-${AWS_DEFAULT_REGION:-$(aws configure get region || true)}}"
[ -n "$REGION" ] || { echo "Set AWS_REGION." >&2; exit 1; }
[ -f "$PARAMS_FILE" ] || { echo "Missing $PARAMS_FILE (copy deploy.params.example)." >&2; exit 1; }
export AWS_REGION="$REGION"

ACCOUNT="$(aws sts get-caller-identity --query Account --output text)"
BUCKET="${ARTIFACT_BUCKET:-${STACK_NAME}-artifacts-${ACCOUNT}-${REGION}}"

if ! aws s3api head-bucket --bucket "$BUCKET" --expected-bucket-owner "$ACCOUNT" 2>/dev/null; then
  echo "Creating private artifact bucket $BUCKET"
  if [ "$REGION" = "us-east-1" ]; then
    aws s3api create-bucket --bucket "$BUCKET" >/dev/null
  else
    aws s3api create-bucket --bucket "$BUCKET" --create-bucket-configuration "LocationConstraint=$REGION" >/dev/null
  fi
  aws s3api put-public-access-block --bucket "$BUCKET" --public-access-block-configuration \
    BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
  aws s3api put-bucket-ownership-controls --bucket "$BUCKET" --ownership-controls 'Rules=[{ObjectOwnership=BucketOwnerEnforced}]'
  aws s3api put-bucket-encryption --bucket "$BUCKET" --server-side-encryption-configuration \
    '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"}}]}'
  aws s3api put-bucket-policy --bucket "$BUCKET" --policy "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Sid\":\"DenyInsecureTransport\",\"Effect\":\"Deny\",\"Principal\":\"*\",\"Action\":\"s3:*\",\"Resource\":[\"arn:aws:s3:::${BUCKET}\",\"arn:aws:s3:::${BUCKET}/*\"],\"Condition\":{\"Bool\":{\"aws:SecureTransport\":\"false\"}}}]}"
fi

# The IAM role needs Glue read on the catalog the data lake resource links point at. Discover
# it from the users link when the params file leaves it empty.
param() { grep -E "^$1=" "$PARAMS_FILE" | tail -1 | cut -d= -f2-; }
EXTRA=()
DB="$(param DataLakeDatabaseName)"
if [ -n "$DB" ] && [ -z "$(param DataLakeSourceAccountId)" ]; then
  TARGET="$(aws glue get-table --database-name "$DB" --name users --query '[Table.TargetTable.CatalogId,Table.TargetTable.DatabaseName]' --output text 2>/dev/null || true)"
  if [ -n "$TARGET" ] && [ "$TARGET" != "None	None" ]; then
    EXTRA+=("DataLakeSourceAccountId=$(cut -f1 <<<"$TARGET")" "DataLakeSourceDatabaseName=$(cut -f2 <<<"$TARGET")")
    echo "Data lake links point at catalog $(cut -f1 <<<"$TARGET"), database $(cut -f2 <<<"$TARGET")"
  else
    echo "Warning: could not read $DB.users; set DataLakeSourceAccountId in $PARAMS_FILE." >&2
  fi
fi

npm run build
aws cloudformation package \
  --template-file "$TEMPLATE" \
  --s3-bucket "$BUCKET" --s3-prefix "$STACK_NAME" \
  --output-template-file dist/packaged.yaml >/dev/null

# Empty values are dropped so the template default applies. shellcheck disable=SC2046
aws cloudformation deploy \
  --stack-name "$STACK_NAME" \
  --template-file dist/packaged.yaml \
  --s3-bucket "$BUCKET" --s3-prefix "$STACK_NAME" \
  --capabilities CAPABILITY_IAM \
  --no-fail-on-empty-changeset \
  --tags project=fcs-timeoff-csv-import \
  ${CHANGESET_ONLY:+--no-execute-changeset} \
  --parameter-overrides $(grep -Ev '^\s*(#|$)|^[A-Za-z]+=$' "$PARAMS_FILE" | tr '\n' ' ') ${EXTRA[@]+"${EXTRA[@]}"}

[ -n "${CHANGESET_ONLY:-}" ] && { echo "Change set created; review and execute it in the console or CLI."; exit 0; }
aws cloudformation describe-stacks --stack-name "$STACK_NAME" --query 'Stacks[0].Outputs' --output table
