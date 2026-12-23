#!/usr/bin/env bash
# 사용법: ./run.sh            (빌드하고 띄운다)
# 끝낼 때: docker compose down  (DB·체인은 메모리에만 있어 멈추면 사라진다)
set -euo pipefail
cd "$(dirname "$0")"
docker compose up --build -d --remove-orphans
echo
echo "화면       : http://localhost:8011"
echo "PostgreSQL : psql postgresql://postgres:postgres@localhost:15441/pay"
echo "체인 RPC   : http://localhost:18545   (chain id 31337)"
echo "로그       : docker compose logs -f pay"
