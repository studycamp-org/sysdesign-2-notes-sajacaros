-- ch10 실시간 게임 순위표 — 교재의 MySQL 자리를 PostgreSQL 로 바꿨다.
-- point_history : 교재의 point 테이블. 이길 때마다 한 줄. Redis 순위표를 다시 만드는 원본이다.
-- leaderboard   : 교재 2단계 「관계형 DB 방식」 순위표. Redis 와 같은 쓰기를 받아 두고 조회 속도를 비교한다.

CREATE TABLE player (
  user_id    text PRIMARY KEY,
  name       text NOT NULL,
  kind       text NOT NULL,              -- agent | you
  color      text NOT NULL DEFAULT '#888',
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE point_history (
  id       bigserial PRIMARY KEY,
  match_id uuid UNIQUE,                  -- 같은 경기 결과가 두 번 와도 한 번만 반영 (멱등)
  user_id  text NOT NULL,
  month    text NOT NULL,                -- '2026-12'
  points   int  NOT NULL DEFAULT 1,      -- 경기 1승 = 1. 시드 데이터만 한 줄에 합쳐 넣는다
  won_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX point_history_month_user ON point_history (month, user_id);

CREATE TABLE leaderboard (
  month       text NOT NULL,
  user_id     text NOT NULL,
  score       int  NOT NULL,
  last_won_at timestamptz NOT NULL,
  PRIMARY KEY (month, user_id)
);
-- 점수 인덱스 (month, score DESC) 는 개발자 패널에서 켜고 끈다.
