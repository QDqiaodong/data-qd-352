#!/bin/sh
set -eu
cd "$(dirname "$0")"
project="qd352-cutover-$$"
cleanup() { docker compose -p "$project" down --volumes --timeout 3; }
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
docker compose -p "$project" up --pull never --abort-on-container-exit --exit-code-from loadgen
