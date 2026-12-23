-- 결제 서비스 (교재 표 3·4). 금액은 교재처럼 문자열로 저장한다.
CREATE TABLE payment_event (
  checkout_id     text PRIMARY KEY,           -- 멱등 키: 같은 값으로 두 번 INSERT 할 수 없다
  store           text NOT NULL,              -- 데모용: 어느 원장에 적을지 (split | onetx | chain)
  fingerprint     text NOT NULL,              -- 같은 키에 다른 내용이 오면 422
  is_payment_done boolean NOT NULL DEFAULT false,
  created_at      timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE payment_order (
  payment_order_id     text PRIMARY KEY,      -- PSP 와 원장이 쓰는 멱등 키
  checkout_id          text NOT NULL REFERENCES payment_event,
  store                text NOT NULL,
  seller_account       text NOT NULL,
  amount               text NOT NULL,
  currency             text NOT NULL,
  card_token           text NOT NULL,         -- 카드 번호가 아니라 PSP 가 준 토큰
  payment_order_status text NOT NULL DEFAULT 'NOT_STARTED',
  ledger_state         text NOT NULL DEFAULT 'NONE',  -- NONE WAIT SUBMITTED RETRY DONE DLQ REVERSED
  wallet_updated       boolean NOT NULL DEFAULT false,
  ledger_updated       boolean NOT NULL DEFAULT false,
  attempts             int NOT NULL DEFAULT 0,
  next_try_at          timestamptz NOT NULL DEFAULT now(),
  last_error           text,
  tx_hash              text,
  block_no             bigint,
  fault                text NOT NULL DEFAULT 'none',  -- 한 번만 터지는 장애. 터지면 none 으로 바뀐다
  created_at           timestamptz NOT NULL DEFAULT now(),
  done_at              timestamptz
);
CREATE INDEX ON payment_order (created_at);
CREATE TABLE order_log (
  id               bigserial PRIMARY KEY,
  payment_order_id text NOT NULL,
  at               timestamptz NOT NULL DEFAULT clock_timestamp(),
  who              text NOT NULL,
  level            text NOT NULL,
  text             text NOT NULL
);
CREATE INDEX ON order_log (payment_order_id);

-- 원장·지갑을 PostgreSQL 에 두는 두 가지 방식. 표 모양은 같고 쓰는 방법만 다르다.
--   split : 교재 순서대로 지갑과 원장을 따로 커밋
--   onetx : 트랜잭션 하나로 묶어 커밋
CREATE SCHEMA split;
CREATE SCHEMA onetx;
CREATE TABLE split.wallet (seller text PRIMARY KEY, balance bigint NOT NULL);
CREATE TABLE split.ledger (
  id bigserial PRIMARY KEY, payment_order_id text NOT NULL, account text NOT NULL,
  debit bigint NOT NULL, credit bigint NOT NULL, reversal boolean NOT NULL DEFAULT false,
  at timestamptz NOT NULL DEFAULT now(), UNIQUE (payment_order_id, account, reversal));
CREATE TABLE onetx.wallet (LIKE split.wallet INCLUDING ALL);
CREATE TABLE onetx.ledger (
  id bigserial PRIMARY KEY, payment_order_id text NOT NULL, account text NOT NULL,
  debit bigint NOT NULL, credit bigint NOT NULL, reversal boolean NOT NULL DEFAULT false,
  at timestamptz NOT NULL DEFAULT now(), UNIQUE (payment_order_id, account, reversal));
