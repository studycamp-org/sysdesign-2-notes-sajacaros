#!/usr/bin/env bash
# 사용법: ./run.sh            (빌드하고 띄운다)
# 끝낼 때: docker compose down  (DB·Redis 는 메모리에만 있어 멈추면 사라진다)
set -euo pipefail
cd "$(dirname "$0")"
docker compose up --build -d --remove-orphans
echo
echo "중계 화면  : http://localhost:8010   (아래 </> 개발자 = 흐름·성능 비교·운영)"
echo "PostgreSQL : psql postgresql://postgres:postgres@localhost:15440/arena"
echo "Redis      : redis-cli -p 16390"
echo "로그       : docker compose logs -f game leaderboard"
