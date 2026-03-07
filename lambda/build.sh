#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# build.sh — Package the Lambda function and Faker dependency layer
#
# Usage:  cd lambda && bash build.sh
#
# Outputs:
#   lambda/function.zip    — handler code
#   lambda/faker_layer.zip — Faker library as a Lambda layer
# ---------------------------------------------------------------------------
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

echo "=== Cleaning previous build artifacts ==="
rm -rf python package function.zip faker_layer.zip

# --------------------------------------------------
# 1. Build the Faker Lambda layer
#    Lambda layers expect libraries under python/
# --------------------------------------------------
echo "=== Installing Faker into python/ directory (Lambda layer format) ==="
pip install faker -t python/ --quiet --no-cache-dir

echo "=== Zipping Faker layer ==="
zip -r9 faker_layer.zip python/ > /dev/null

echo "  -> faker_layer.zip  ($(du -sh faker_layer.zip | cut -f1))"

# --------------------------------------------------
# 2. Package the handler code
# --------------------------------------------------
echo "=== Zipping Lambda function code ==="
zip -j function.zip handler.py > /dev/null

echo "  -> function.zip     ($(du -sh function.zip | cut -f1))"

# --------------------------------------------------
# 3. Cleanup temporary directories
# --------------------------------------------------
rm -rf python/

echo ""
echo "=== Build complete ==="
echo "Artifacts ready for Terraform deployment."
