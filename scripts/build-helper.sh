#!/usr/bin/env bash
# Build the Chrome/Edge MV3 helper zip into static/login-helper.zip
set -euo pipefail
cd "$(dirname "$0")/.."

rm -f static/login-helper.zip
(cd login-helper && zip -r ../static/login-helper.zip . -x '*.DS_Store' -x '__MACOSX/*')
echo "built static/login-helper.zip"
