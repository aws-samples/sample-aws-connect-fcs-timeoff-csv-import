#!/usr/bin/env bash
# Grant the importer role read access to the two data lake tables it queries.
# Run once after the first deploy, as a Lake Formation data lake administrator:
#
#   STACK_NAME=fcs-timeoff-import DATA_LAKE_DATABASE=<glue db with the links> bash scripts/grant-lake-formation.sh
#
# The tables are resource links to the Connect data lake, so it is a two-step grant:
#   1. DESCRIBE on each resource link (a link accepts nothing else), and
#   2. SELECT on the link's target table in the source catalog (SELECT only).
# This is a separate step, not a template resource, because CloudFormation can issue Lake
# Formation grants only when the deploying principal is a data lake administrator.
set -euo pipefail

STACK_NAME="${STACK_NAME:-fcs-timeoff-import}"
DB="${DATA_LAKE_DATABASE:?Set DATA_LAKE_DATABASE to the Glue database holding the resource links.}"
ROLE="$(aws cloudformation describe-stacks --stack-name "$STACK_NAME" --query "Stacks[0].Outputs[?OutputKey=='ImporterRoleArn'].OutputValue" --output text)"
[ -n "$ROLE" ] && [ "$ROLE" != "None" ] || { echo "No ImporterRoleArn output on stack $STACK_NAME." >&2; exit 1; }

for TABLE in users shift_activities; do
  read -r CATALOG TARGET_DB TARGET_TABLE < <(aws glue get-table --database-name "$DB" --name "$TABLE" \
    --query '[Table.TargetTable.CatalogId,Table.TargetTable.DatabaseName,Table.TargetTable.Name]' --output text)
  [ "$CATALOG" != "None" ] || { echo "$DB.$TABLE is not a resource link." >&2; exit 1; }

  echo "DESCRIBE on link $DB.$TABLE"
  aws lakeformation grant-permissions --principal "DataLakePrincipalIdentifier=$ROLE" --permissions DESCRIBE \
    --resource "{\"Table\":{\"DatabaseName\":\"$DB\",\"Name\":\"$TABLE\"}}"

  echo "SELECT on target $CATALOG:$TARGET_DB.$TARGET_TABLE"
  aws lakeformation grant-permissions --principal "DataLakePrincipalIdentifier=$ROLE" --permissions SELECT \
    --resource "{\"Table\":{\"CatalogId\":\"$CATALOG\",\"DatabaseName\":\"$TARGET_DB\",\"Name\":\"$TARGET_TABLE\"}}"
done
echo "Granted. The importer role can now run the two lookup queries."
