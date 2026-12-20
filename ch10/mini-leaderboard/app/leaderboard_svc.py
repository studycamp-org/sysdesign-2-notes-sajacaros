"""순위표 서비스 (교재 그림 7·16·17).

쓰기  POST /v1/scores          point 기록(PG) → RDB 순위표 UPSERT(PG, 비교용) → ZINCRBY(Redis)
읽기  GET  /v1/scores          상위 10명      engine=redis | pg
      GET  /v1/scores/{user}   내 순위 + 위아래 4명
운영  /admin/*                 시드, 인덱스, 동점 방식, 장애·복구, 새 달, 성능 비교
"""
import asyncio
import datetime as dt
import random
import statistics
import time
import traceback

import asyncpg

from fastapi import Body

from catalog import AGENT_START, AGENTS, BOT_MAX, YOU, YOU_START
from common import (DB, R, R1, ApiError, _ms, cfg, lb_key, make_app, note, pairs, rc, set_cfg, show_sql,
                    trace)

app = make_app("leaderboard")
db = DB()

# 「먼저 도달한 사람 우선」: 점수 뒷자리에 (큰 수 − 도달 시각)을 섞는다. 먼저 도달할수록 값이 커서 앞에 선다.
TIE_BASE = 10**10
TIE_MAX = 9_999_999_999


def composite(score: int, epoch: int) -> int:
    return score * TIE_BASE + (TIE_MAX - epoch)


# ── PostgreSQL 쿼리 (교재 2단계 관계형 DB 방식) ───────────────────────────
ORDER = {
    "redis": 'score DESC, user_id COLLATE "C" DESC',   # Redis 와 같은 줄: 동점이면 멤버 바이트 역순
    "same": 'score DESC, user_id COLLATE "C" DESC',
    "time": "score DESC, last_won_at ASC",
}


def rank_expr(tie: str) -> str:
    return "RANK() OVER (ORDER BY score DESC)" if tie == "same" else f"ROW_NUMBER() OVER (ORDER BY {ORDER[tie]})"


def pg_top_sql(tie: str) -> str:
    return f"""
SELECT user_id, score, {rank_expr(tie)} AS rank
FROM leaderboard
WHERE month = $1
ORDER BY {ORDER[tie]}
LIMIT $2"""


def pg_me_sql(tie: str) -> str:
    return f"""
WITH ranked AS (
  SELECT user_id, score,
         ROW_NUMBER() OVER (ORDER BY {ORDER[tie]}) AS pos,
         {rank_expr(tie)} AS rank
  FROM leaderboard
  WHERE month = $1
), me AS (SELECT pos FROM ranked WHERE user_id = $2)
SELECT r.user_id, r.score, r.rank, r.pos
FROM ranked r, me
WHERE r.pos BETWEEN me.pos - 4 AND me.pos + 4
ORDER BY r.pos"""


PG_RANK_BOOK = """
SELECT rank FROM (
  SELECT user_id, RANK() OVER (ORDER BY score DESC) AS rank
  FROM leaderboard
  WHERE month = $1
) t
WHERE user_id = $2"""

PG_RANK_COUNT = """
SELECT count(*) + 1 AS rank
FROM leaderboard
WHERE month = $1
  AND score > (SELECT score FROM leaderboard WHERE month = $1 AND user_id = $2)"""

UPSERT = """
INSERT INTO leaderboard (month, user_id, score, last_won_at)
VALUES ($1, $2, 1, $3)
ON CONFLICT (month, user_id)
DO UPDATE SET score = leaderboard.score + 1, last_won_at = EXCLUDED.last_won_at"""


# ── 작업(시드·복구·인덱스) ────────────────────────────────────────────────
_job_task: asyncio.Task | None = None


async def job_state() -> dict:
    return await R1.hgetall("job")


async def job_running() -> bool:
    return (await R1.hget("job", "state")) == "running"


async def job_step(step: str, pct: float | None = None):
    m = {"step": step}
    if pct is not None:
        m["pct"] = str(round(pct, 1))
    await R1.hset("job", mapping=m)


def start_job(name: str, coro_fn, *args):
    global _job_task
    if _job_task and not _job_task.done():
        raise ApiError(409, "busy", "다른 작업이 아직 돌고 있습니다")

    async def runner():
        t0 = time.time()
        await R1.delete("job")
        await R1.hset("job", mapping={"name": name, "state": "running", "step": "시작", "pct": "0",
                                      "started": str(t0)})
        try:
            msg = await coro_fn(*args)
            await R1.hset("job", mapping={"state": "done", "pct": "100", "step": "끝",
                                          "secs": str(round(time.time() - t0, 1)), "msg": msg or ""})
        except Exception as e:
            traceback.print_exc()
            await R1.hset("job", mapping={"state": "error", "msg": f"{type(e).__name__}: {e}",
                                          "secs": str(round(time.time() - t0, 1))})

    _job_task = asyncio.create_task(runner())


async def rebuild_redis(month: str, tie: str) -> int:
    """교재 4단계 「장애 복구」: point 기록을 사용자별로 합쳐 정렬 집합을 처음부터 다시 만든다."""
    k = lb_key(month)
    await R.delete(k, k + ":tie")
    total = await db.fetchval("SELECT count(*) FROM leaderboard WHERE month = $1", month, quiet=True) or 1
    q = """SELECT user_id, sum(points)::int AS score, extract(epoch FROM max(won_at))::bigint AS ep
           FROM point_history WHERE month = $1 GROUP BY user_id"""
    done = 0
    await job_step("PG point 기록을 사용자별로 합치는 중 (GROUP BY)", 0)
    async with db.pool.acquire() as conn:
        async with conn.transaction():
            batch: list = []

            async def flush():
                nonlocal done
                if not batch:
                    return
                pipe = R.pipeline(transaction=False)
                pipe.zadd(k, {u: s for u, s, _ in batch})
                if tie == "time":
                    pipe.zadd(k + ":tie", {u: composite(s, ep) for u, s, ep in batch})
                await pipe.execute()
                done += len(batch)
                batch.clear()
                await job_step(f"Redis 에 ZADD 하는 중 ({done:,}명)", min(99, done / total * 100))

            async for row in conn.cursor(q, month, prefetch=20000):
                batch.append((row["user_id"], row["score"], row["ep"]))
                if len(batch) >= 20000:
                    await flush()
            await flush()
    return done


async def job_seed(n: int):
    c = await cfg()
    month = c["month"]
    await job_step("PG 비우기 (TRUNCATE)", 1)
    await db.execute("TRUNCATE leaderboard, point_history RESTART IDENTITY", quiet=True)
    await db.execute("DROP INDEX IF EXISTS leaderboard_month_score", quiet=True)
    chunk = 250_000
    for lo in range(1, n + 1, chunk):
        hi = min(n, lo + chunk - 1)
        await job_step(f"봇 넣는 중 ({hi:,} / {n:,})", hi / n * 40)
        await db.execute(f"""
            INSERT INTO leaderboard (month, user_id, score, last_won_at)
            SELECT $1, 'bot' || lpad(g::text, 7, '0'),
                   LEAST({BOT_MAX}, 1 + floor({BOT_MAX} * power(random(), 1.6)))::int,
                   now() - random() * interval '19 days'
            FROM generate_series($2::int, $3::int) g""", month, lo, hi, quiet=True)
    await job_step("에이전트 24명 + 나 넣기", 41)
    now = dt.datetime.now(dt.timezone.utc)
    for uid, name, color, _ in AGENTS:
        await db.execute("INSERT INTO player (user_id, name, kind, color) VALUES ($1,$2,'agent',$3) "
                         "ON CONFLICT DO NOTHING", uid, name, color, quiet=True)
        await db.execute("INSERT INTO leaderboard VALUES ($1,$2,$3,$4)", month, uid,
                         random.randint(*AGENT_START), now - dt.timedelta(minutes=random.randint(1, 600)),
                         quiet=True)
    await db.execute("INSERT INTO player (user_id, name, kind, color) VALUES ($1,$2,'you',$3) "
                     "ON CONFLICT DO NOTHING", *YOU, quiet=True)
    await db.execute("INSERT INTO leaderboard VALUES ($1,$2,$3,$4)", month, YOU[0], YOU_START,
                     now - dt.timedelta(days=1), quiet=True)
    await job_step("point 기록 만들기 (시드는 사용자마다 한 줄에 합침)", 45)
    await db.execute("""INSERT INTO point_history (match_id, user_id, month, points, won_at)
                        SELECT gen_random_uuid(), user_id, month, score, last_won_at
                        FROM leaderboard WHERE month = $1""", month, quiet=True)
    if c["index"] == "1":
        await job_step("점수 인덱스 다시 만들기", 60)
        await db.execute("CREATE INDEX leaderboard_month_score ON leaderboard (month, score DESC)", quiet=True)
    await job_step("VACUUM ANALYZE", 65)
    await db.execute("VACUUM ANALYZE leaderboard", quiet=True)
    await db.execute("VACUUM ANALYZE point_history", quiet=True)
    await set_cfg(players=n, redis_down=0)
    cnt = await rebuild_redis(month, c["tie"])
    return f"봇 {n:,}명 + 에이전트 {len(AGENTS)}명 + 나 → Redis {cnt:,}명"


async def job_recover():
    c = await cfg()
    cnt = await rebuild_redis(c["month"], c["tie"])
    await set_cfg(redis_down=0)
    return f"point 기록에서 {cnt:,}명을 다시 넣었다"


async def job_index(on: bool):
    if on:
        await job_step("CREATE INDEX leaderboard_month_score ON leaderboard (month, score DESC)", 10)
        await db.execute("CREATE INDEX IF NOT EXISTS leaderboard_month_score ON leaderboard (month, score DESC)",
                         quiet=True)
        await job_step("VACUUM ANALYZE leaderboard", 70)
        await db.execute("VACUUM ANALYZE leaderboard", quiet=True)
    else:
        await job_step("DROP INDEX leaderboard_month_score", 50)
        await db.execute("DROP INDEX IF EXISTS leaderboard_month_score", quiet=True)
    await set_cfg(index=1 if on else 0)
    return "점수 인덱스 " + ("켬" if on else "끔")


async def job_tie(mode: str):
    c = await cfg()
    k = lb_key(c["month"])
    if mode == "time":
        # 점수 형식이 바뀌므로 정렬 집합을 PG 에서 다시 만든다
        await set_cfg(tie=mode)
        cnt = await rebuild_redis(c["month"], "time")
        return f"합친 점수 키 {k}:tie 를 {cnt:,}명으로 다시 만들었다"
    await R.delete(k + ":tie")
    await set_cfg(tie=mode)
    return f"동점 처리: {mode}"


@app.on_event("startup")
async def startup():
    await db.open()
    if (await R1.hget("job", "state")) == "running":   # 지난번 컨테이너가 작업 중에 죽었다
        await R1.hset("job", mapping={"state": "error", "msg": "서비스가 다시 시작돼 작업이 끊겼다"})
    has_rows = await db.fetchval("SELECT EXISTS (SELECT 1 FROM leaderboard)", quiet=True)
    if not has_rows:
        await R1.delete("cfg")
        start_job("처음 시드 (봇 10만 명)", job_seed, 100_000)


# ── 쓰기 ────────────────────────────────────────────────────────────────
@app.post("/v1/scores")
async def add_score(body: dict = Body(...)):
    uid, match_id = body["user_id"], body.get("match_id")
    if await job_running():
        raise ApiError(503, "busy", "순위표 작업 중이라 점수를 받지 않습니다 (실제로는 메시지 큐에 쌓아 둔다)")
    c = await cfg()
    month, k = c["month"], lb_key(c["month"])
    row = await db.fetchrow("""
        INSERT INTO point_history (match_id, user_id, month)
        VALUES ($1, $2, $3)
        ON CONFLICT (match_id) DO NOTHING
        RETURNING id, won_at""", match_id, uid, month)
    if row is None:
        note("note", "같은 match_id 가 이미 기록됨 → 점수를 다시 올리지 않는다 (멱등)")
        return {"user_id": uid, "dup": True, "trace": trace()}
    await db.execute(UPSERT, month, uid, row["won_at"])      # RDB 순위표 (비교용)
    if c["redis_down"] == "1":
        note("redis", f"ZINCRBY {k} 1 {uid}", error="연결 실패 (장애 실험 중)")
        raise ApiError(503, "redis_down", "Redis 장애: point 기록은 남았고 Redis 순위표에는 못 넣었다")
    score = int(float(await rc("ZINCRBY", k, 1, uid)))
    if c["tie"] == "time":
        ep = int(row["won_at"].timestamp())
        await rc("ZADD", k + ":tie", composite(score, ep), uid)
    return {"user_id": uid, "score": score, "trace": trace()}


# ── 읽기: Redis ─────────────────────────────────────────────────────────
def _redis_ok(c):
    if c["redis_down"] == "1":
        note("redis", "ZREVRANGE …", error="연결 실패 (장애 실험 중)")
        raise ApiError(503, "redis_down", "Redis 장애 중입니다. PostgreSQL 로 읽거나 복구하세요")


def _zkey(c) -> str:
    k = lb_key(c["month"])
    return k + ":tie" if c["tie"] == "time" else k


def _decode(c, rows) -> list[tuple[str, int]]:
    if c["tie"] == "time":
        return [(m, int(s) // TIE_BASE) for m, s in rows]
    return [(m, int(s)) for m, s in rows]


async def _ranked(c, rows: list[tuple[str, int]], start: int) -> list[dict]:
    if c["tie"] == "same":
        # 같은 순위 = 나보다 점수가 높은 사람 수 + 1
        rank = {}
        for s in sorted({s for _, s in rows}, reverse=True):
            rank[s] = int(await rc("ZCOUNT", lb_key(c["month"]), f"({s}", "+inf")) + 1
        return [{"user_id": m, "score": s, "rank": rank[s]} for m, s in rows]
    return [{"user_id": m, "score": s, "rank": start + i + 1} for i, (m, s) in enumerate(rows)]


async def redis_top(c, n=10):
    _redis_ok(c)
    rows = _decode(c, pairs(await rc("ZREVRANGE", _zkey(c), 0, n - 1, "WITHSCORES")))
    total = int(await rc("ZCARD", _zkey(c)))
    return await _ranked(c, rows, 0), total


async def redis_me(c, uid):
    _redis_ok(c)
    kk = _zkey(c)
    pos = await rc("ZREVRANK", kk, uid)
    if pos is None:
        return None, []
    pos = int(pos)
    lo = max(0, pos - 4)
    rows = _decode(c, pairs(await rc("ZREVRANGE", kk, lo, pos + 4, "WITHSCORES")))
    items = await _ranked(c, rows, lo)
    me = next(x for x in items if x["user_id"] == uid)
    return me, items


# ── 읽기: PostgreSQL ────────────────────────────────────────────────────
async def pg_top(c, n=10):
    rows = await db.fetch(pg_top_sql(c["tie"]), c["month"], n)
    return [{"user_id": r["user_id"], "score": r["score"], "rank": r["rank"]} for r in rows], None


async def pg_me(c, uid):
    """교재 방식: 전체를 순위 매긴 뒤 내 줄을 찾는다. 인원이 많으면 오래 걸려서 5초에서 끊는다."""
    q = pg_me_sql(c["tie"])
    t0 = time.perf_counter()
    try:
        async with db.pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute("SET LOCAL statement_timeout = '5s'")
                rows = await conn.fetch(q, c["month"], uid)
    except asyncpg.QueryCanceledError:
        note("sql", show_sql(q, (c["month"], uid)), ms=_ms(t0), error="statement_timeout 5s 초과")
        raise ApiError(504, "pg_timeout", "PostgreSQL 이 5초 안에 내 순위를 못 냈다 (전체 정렬)")
    note("sql", show_sql(q, (c["month"], uid)), ms=_ms(t0), info=f"{len(rows)} rows")
    items = [{"user_id": r["user_id"], "score": r["score"], "rank": r["rank"]} for r in rows]
    me = next((x for x in items if x["user_id"] == uid), None)
    return me, items


@app.get("/v1/scores")
async def top(engine: str = "redis", n: int = 10):
    c = await cfg()
    t0 = time.perf_counter()
    items, total = await (pg_top(c, n) if engine == "pg" else redis_top(c, n))
    return {"engine": engine, "items": items, "total": total, "tie": c["tie"], "month": c["month"],
            "ms": round((time.perf_counter() - t0) * 1000, 2), "trace": trace()}


@app.get("/v1/scores/{uid}")
async def me(uid: str, engine: str = "redis"):
    c = await cfg()
    t0 = time.perf_counter()
    m, items = await (pg_me(c, uid) if engine == "pg" else redis_me(c, uid))
    return {"engine": engine, "me": m, "near": items,
            "ms": round((time.perf_counter() - t0) * 1000, 2), "trace": trace()}


# ── 운영 ────────────────────────────────────────────────────────────────
@app.get("/admin/state")
async def state():
    c = await cfg()
    k = lb_key(c["month"])
    out = {"cfg": c, "job": await job_state(), "key": k}
    if c["redis_down"] != "1":
        info = await R.info("memory")
        out["redis"] = {"card": await R.zcard(k), "mem": info.get("used_memory_human"),
                        "tie_key": await R.exists(k + ":tie")}
    sizes = await db.fetchrow("""
        SELECT pg_size_pretty(pg_table_size('leaderboard')) AS lb,
               pg_size_pretty(pg_indexes_size('leaderboard')) AS lb_idx,
               pg_size_pretty(pg_total_relation_size('point_history')) AS ph,
               (SELECT reltuples::bigint FROM pg_class WHERE relname = 'point_history') AS ph_rows""",
                              quiet=True)
    out["pg"] = dict(sizes)
    return out


@app.post("/admin/seed")
async def seed(body: dict = Body(...)):
    n = int(body.get("n", 100_000))
    if n not in (10_000, 100_000, 1_000_000, 5_000_000):
        raise ApiError(400, "bad_n", "1만·10만·100만·500만 중에서 고르세요")
    start_job(f"시드 (봇 {n:,}명)", job_seed, n)
    return {"ok": True}


@app.post("/admin/index")
async def index(body: dict = Body(...)):
    start_job("점수 인덱스 " + ("만들기" if body.get("on") else "지우기"), job_index, bool(body.get("on")))
    return {"ok": True}


@app.post("/admin/tie")
async def tie(body: dict = Body(...)):
    mode = body.get("mode")
    if mode not in ORDER:
        raise ApiError(400, "bad_mode", "redis | same | time")
    start_job("동점 처리 바꾸기", job_tie, mode)
    return {"ok": True}


@app.post("/admin/crash")
async def crash():
    """Redis 장애 흉내: 순위표 DB(0번)를 통째로 비우고, 복구 전까지 Redis 를 못 쓰는 상태로 둔다."""
    await R.flushdb()
    await set_cfg(redis_down=1)
    note("redis", "FLUSHDB", info="순위표가 메모리에서 사라짐")
    return {"ok": True, "trace": trace()}


@app.post("/admin/recover")
async def recover():
    start_job("장애 복구 (point 기록 → Redis)", job_recover)
    return {"ok": True}


@app.post("/admin/month")
async def month(body: dict = Body(...)):
    c = await cfg()
    y, m = map(int, c["month"].split("-"))
    if body.get("dir") == "next":
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    else:
        today = dt.date.today()
        y, m = today.year, today.month
    nm = f"{y:04d}-{m:02d}"
    await set_cfg(month=nm)
    return {"ok": True, "month": nm, "key": lb_key(nm)}


# ── 성능 비교 ───────────────────────────────────────────────────────────
async def _time(fn, budget=2.5, max_runs=5):
    runs = []
    t_all = time.perf_counter()
    while len(runs) < max_runs:
        t0 = time.perf_counter()
        res = await fn()
        runs.append((time.perf_counter() - t0) * 1000)
        if time.perf_counter() - t_all > budget:
            break
    return round(statistics.median(runs), 2), len(runs), res


async def _plan(sql, *args) -> list[str]:
    rows = await db.fetch("EXPLAIN (COSTS OFF) " + sql, *args, quiet=True)
    return [r[0] for r in rows]


@app.post("/admin/bench")
async def bench(body: dict = Body(...)):
    c = await cfg()
    if c["redis_down"] == "1":
        raise ApiError(503, "redis_down", "Redis 장애 중에는 비교할 수 없습니다")
    month, k = c["month"], lb_key(c["month"])
    n = await R.zcard(k)
    if n == 0:
        raise ApiError(400, "empty", "이번 달 순위표가 비어 있습니다")
    where = body.get("where", "mid")
    pos = {"top": 2, "p1": n // 100, "mid": n // 2, "bottom": n - 1}.get(where, n // 2)
    uid = (await R.zrevrange(k, pos, pos))[0]
    r = await R.zrevrank(k, uid)

    async def redis(*cmd):
        return await R.execute_command(*cmd)

    async def pg(sql, *args):
        return await db.fetch(sql, *args, quiet=True)

    top_sql = pg_top_sql("redis")
    me_sql = pg_me_sql("redis")
    cases = [
        ("상위 10명", "Redis", f"ZREVRANGE {k} 0 9 WITHSCORES", "O(log n + 10)",
         lambda: redis("ZREVRANGE", k, 0, 9, "WITHSCORES"), None),
        ("상위 10명", "PostgreSQL", show_sql(top_sql, (month, 10)), "인덱스 없으면 전체 정렬",
         lambda: pg(top_sql, month, 10), (top_sql, month, 10)),
        ("내 순위", "Redis", f"ZREVRANK {k} {uid}", "O(log n)",
         lambda: redis("ZREVRANK", k, uid), None),
        ("내 순위", "PostgreSQL · 교재 방식", show_sql(PG_RANK_BOOK, (month, uid)), "늘 전체 정렬",
         lambda: pg(PG_RANK_BOOK, month, uid), (PG_RANK_BOOK, month, uid)),
        ("내 순위", "PostgreSQL · COUNT", show_sql(PG_RANK_COUNT, (month, uid)), "나보다 높은 사람 수만큼",
         lambda: pg(PG_RANK_COUNT, month, uid), (PG_RANK_COUNT, month, uid)),
        ("위아래 4명", "Redis", f"ZREVRANK → ZREVRANGE {k} {max(0, r - 4)} {r + 4}", "O(log n + 9)",
         lambda: redis("ZREVRANGE", k, max(0, r - 4), r + 4, "WITHSCORES"), None),
        ("위아래 4명", "PostgreSQL", show_sql(me_sql, (month, uid)), "늘 전체 정렬",
         lambda: pg(me_sql, month, uid), (me_sql, month, uid)),
    ]
    out = []
    for what, engine, cmd, cost, fn, plan_args in cases:
        ms, runs, _ = await _time(fn)
        plan = await _plan(*plan_args) if plan_args else []
        out.append({"what": what, "engine": engine, "cmd": cmd, "cost": cost, "ms": ms, "runs": runs,
                    "plan": plan})
    return {"user_id": uid, "rank": r + 1, "n": n, "index": c["index"] == "1", "results": out}
