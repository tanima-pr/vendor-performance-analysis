#!/usr/bin/env bash
# Upload the daily Parquet partitions in landing/ to S3 (simulates daily file drops arriving in the lake).
# `aws s3 sync` only copies new or changed files, so rerunning it is cheap and safe.
#
# Usage: scripts/upload_to_s3.sh [bucket] [local_dir]
set -euo pipefail

BUCKET="${1:-${S3_BUCKET:-vendor-pipeline-landing-078548899699}}"
SRC="${2:-landing}"
AWS="${AWS_CLI:-aws}"

for table in sales purchases prices; do
  echo "Syncing ${SRC}/${table} -> s3://${BUCKET}/landing/${table}"
  "$AWS" s3 sync "${SRC}/${table}" "s3://${BUCKET}/landing/${table}" --only-show-errors
done

echo "Done. Objects in bucket:"
"$AWS" s3 ls "s3://${BUCKET}/landing/" --recursive --summarize | tail -2
