#!/usr/bin/env bash
# Run the real-provider check against Amazon Bedrock.
#
#   AWS_PROFILE=<your profile> ./bench/run_bedrock.sh
#
# Sends about 20 streaming requests through the service to Bedrock and writes
# bench/results/bedrock_check.json. The 1,000-session load benchmark is run
# only against the simulated providers (bench/run_bench.py): replaying it
# against a real model would measure the account's Bedrock quota, not this
# service, and would cost real money.
set -euo pipefail
cd "$(dirname "$0")/.."

: "${AWS_PROFILE:?set AWS_PROFILE (or export AWS credentials and set AWS_PROFILE=default)}"
export AWS_REGION="${AWS_REGION:-us-west-2}"
export BEDROCK_MODEL_ID="${BEDROCK_MODEL_ID:-us.anthropic.claude-sonnet-4-6}"
export BEDROCK_FALLBACK_MODEL_ID="${BEDROCK_FALLBACK_MODEL_ID:-us.anthropic.claude-haiku-4-5-20251001-v1:0}"

uv run python bench/bedrock_check.py "$@"
