#!/usr/bin/env bash
# Print a private link to the dashboard that works for 12 hours. The bucket stays private.
set -euo pipefail
BUCKET="${BUCKET:-smogscope-dl-455977}"
aws s3 presign "s3://$BUCKET/dashboard/index.html" --expires-in 43200
