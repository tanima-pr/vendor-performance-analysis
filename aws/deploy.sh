#!/usr/bin/env bash
# Build and deploy the landing-check Lambda. Safe to rerun: it updates the same stack.
# Needs an AWS login that can create IAM roles (e.g. AWS CloudShell), not the S3-only pipeline user.
#
# Usage: aws/deploy.sh you@example.com [bucket]
#        aws/deploy.sh --build-only        (just make aws/build/, no AWS calls)
set -euo pipefail
cd "$(dirname "$0")"

REGION="${AWS_REGION:-us-east-2}"
STACK="${STACK_NAME:-vendor-landing-check}"
PYTHON="${PYTHON:-python3}"
AWS="${AWS_CLI:-aws}"

[ $# -ge 1 ] || { echo "Usage: $0 alert-email [bucket]   (or --build-only)" >&2; exit 2; }

# 1. Build: our code plus DuckDB compiled for Lambda (Linux, ARM), whatever machine this runs on.
rm -rf build
"$PYTHON" -m pip install --quiet --disable-pip-version-check --target build --no-deps \
  --only-binary=:all: --python-version 3.13 --implementation cp \
  --platform manylinux_2_28_aarch64 --platform manylinux_2_26_aarch64 \
  -r requirements.txt
cp handler.py ../scripts/check_landing_day.py build/
echo "Built: $(du -sh build | cut -f1) unzipped (Lambda's limit is 250 MB)"
[ "$1" != "--build-only" ] || exit 0

EMAIL="$1"
BUCKET="${2:-${S3_BUCKET:-vendor-pipeline-landing-078548899699}}"

# 2. Let the bucket send events to EventBridge. This call replaces the bucket's whole notification
#    config, so stop if someone has set up anything else there.
current="$("$AWS" s3api get-bucket-notification-configuration --bucket "$BUCKET" --region "$REGION" --output json)"
case "$current" in
  *EventBridgeConfiguration*) ;;
  ""|"{}") "$AWS" s3api put-bucket-notification-configuration --bucket "$BUCKET" --region "$REGION" \
             --notification-configuration '{"EventBridgeConfiguration": {}}' ;;
  *) echo "$BUCKET already has other notifications; turn on EventBridge by hand." >&2; exit 1 ;;
esac

# 3. Upload the code and create or update the stack.
"$AWS" cloudformation package --region "$REGION" --template-file template.yml \
  --s3-bucket "$BUCKET" --s3-prefix lambda-artifacts --output-template-file packaged.yml >/dev/null
"$AWS" cloudformation deploy --region "$REGION" --template-file packaged.yml --stack-name "$STACK" \
  --capabilities CAPABILITY_IAM --no-fail-on-empty-changeset \
  --parameter-overrides "LandingBucket=$BUCKET" "AlertEmail=$EMAIL"
"$AWS" cloudformation describe-stacks --region "$REGION" --stack-name "$STACK" \
  --query 'Stacks[0].Outputs' --output table
echo "If this is the first deploy, confirm the subscription email from AWS or no alerts will arrive."
