"""두 서비스가 같이 쓰는 도구.

- 추적(trace): 요청 하나가 한 일(서비스 호출·SQL·Redis 명령)을 요청별 목록에 모아 응답에 실어 보낸다.
  게임 서비스는 순위표 서비스가 돌려준 추적을 이어 붙여 개발자 패널의 「흐름」 탭에 보여 준다.
- 설정·작업 상태는 Redis DB 1 에 둔다. 순위표가 있는 DB 0 을 「장애」로 비워도 설정은 남는다.
"""
import asyncio
import contextvars
import datetime as dt
import os
import re
import textwrap
import time

import asyncpg
import httpx
import redis.asyncio as aioredis
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

SERVICE = os.environ.get("SERVICE", "?")
REDIS_HOST = os.environ.get("REDIS_HOST", "redis")
R = aioredis.Redis(host=REDIS_HOST, port=6379, db=0, decode_responses=True)   # 순위표
R1 = aioredis.Redis(host=REDIS_HOST, port=6379, db=1, decode_responses=True)  # 설정·작업 상태

DEFAULT_CFG = {
    "month": dt.date.today().strftime("%Y-%m"),
    "tie": "redis",        # redis(멤버 사전 역순) | same(같은 순위) | time(먼저 도달한 사람 우선)
    "index": "0",          # leaderboard (month, score DESC) 인덱스
    "redis_down": "0",     # 「장애」 상태: 순위표 서비스가 Redis 를 못 쓴다
    "speed": "1",          # 에이전트 시뮬레이터 속도 0 | 1 | 3
    "players": "0",        # 시드한 봇 수
}


async def cfg() -> dict:
    return {**DEFAULT_CFG, **(await R1.hgetall("cfg"))}


async def set_cfg(**kw):
    await R1.hset("cfg", mapping={k: str(v) for k, v in kw.items()})


def lb_key(month: str) -> str:
    """교재 그림 8의 leaderboard_feb_2021 처럼 달마다 키 하나."""
    return "leaderboard_" + month.replace("-", "_")


# ── 추적 ───────────────────────────────────────────────────────────────
_trace: contextvars.ContextVar[list | None] = contextvars.ContextVar("trace", default=None)


def trace_start() -> list:
    tr: list = []
    _trace.set(tr)
    return tr


def trace() -> list:
    return _trace.get() or []


def note(kind: str, text: str, **kw):
    tr = _trace.get()
    if tr is not None:
        tr.append({"svc": SERVICE, "kind": kind, "text": text, **kw})


def make_app(title: str) -> FastAPI:
    app = FastAPI(title=title)

    @app.middleware("http")
    async def _mw(request: Request, call_next):
        trace_start()
        return await call_next(request)

    @app.exception_handler(ApiError)
    async def _api_error(request: Request, exc: "ApiError"):
        return JSONResponse({"error": exc.code, "message": exc.message, "trace": trace()}, status_code=exc.status)

    @app.get("/healthz")
    async def healthz():
        return {"ok": True}

    return app


class ApiError(Exception):
    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status, self.code, self.message = status, code, message


def _ms(t0: float) -> float:
    return round((time.perf_counter() - t0) * 1000, 2)


def _short(v) -> str:
    if v is None:
        return "(nil)"
    if isinstance(v, (list, tuple)):
        return f"{len(v)}개 값"
    s = str(v)
    return s if len(s) < 40 else s[:37] + "…"


# ── Redis ──────────────────────────────────────────────────────────────
async def rc(*args, quiet=False):
    """Redis 명령 하나. 명령 문자열 그대로 추적에 남긴다."""
    t0 = time.perf_counter()
    res = await R.execute_command(*args)
    if not quiet:
        note("redis", " ".join(str(a) for a in args), ms=_ms(t0), info=_short(res))
    return res


def pairs(flat) -> list[tuple[str, float]]:
    """ZREVRANGE … WITHSCORES 응답을 (멤버, 점수) 목록으로."""
    if not flat:
        return []
    if isinstance(flat[0], (list, tuple)):
        return [(m, float(s)) for m, s in flat]
    return [(flat[i], float(flat[i + 1])) for i in range(0, len(flat), 2)]


# ── DB ─────────────────────────────────────────────────────────────────
def _lit(v):
    if v is None:
        return "NULL"
    if isinstance(v, (str, dt.date, dt.datetime)):
        return f"'{v}'"
    return str(v)


def show_sql(q: str, args) -> str:
    q = textwrap.dedent(q).strip("\n")
    return re.sub(r"\$(\d+)", lambda m: _lit(args[int(m.group(1)) - 1]), q)


class DB:
    """asyncpg 풀을 감싸 실행한 SQL 을 추적에 남긴다."""

    def __init__(self):
        self.pool: asyncpg.Pool | None = None

    async def open(self):
        for _ in range(60):
            try:
                self.pool = await asyncpg.create_pool(os.environ["DB_DSN"], min_size=2, max_size=30,
                                                      command_timeout=120)
                return
            except Exception:
                await asyncio.sleep(1)
        raise RuntimeError("DB 연결 실패")

    async def _run(self, how, q, args, quiet):
        t0 = time.perf_counter()
        async with self.pool.acquire() as conn:
            res = await getattr(conn, how)(q, *args)
        if not quiet:
            info = res if how == "execute" else (f"{len(res)} rows" if how == "fetch" else
                                                 ("1 row" if res is not None else "0 rows"))
            note("sql", show_sql(q, args), ms=_ms(t0), info=str(info))
        return res

    async def fetch(self, q, *a, quiet=False):
        return await self._run("fetch", q, a, quiet)

    async def fetchrow(self, q, *a, quiet=False):
        return await self._run("fetchrow", q, a, quiet)

    async def fetchval(self, q, *a, quiet=False):
        return await self._run("fetchval", q, a, quiet)

    async def execute(self, q, *a, quiet=False):
        return await self._run("execute", q, a, quiet)


# ── 서비스 사이 호출 ─────────────────────────────────────────────────────
_http = httpx.AsyncClient(timeout=120)


async def call(method: str, svc: str, path: str, quiet=False, **kw) -> dict:
    """다른 서비스를 부르고, 그쪽 추적을 내 추적 뒤에 이어 붙인다."""
    t0 = time.perf_counter()
    r = await _http.request(method, f"http://{svc}:8000{path}", **kw)
    body = r.json()
    if not quiet:
        note("call", f"{method} {path}", to=svc, status=r.status_code, ms=_ms(t0))
        tr = _trace.get()
        if tr is not None:
            tr.extend(body.get("trace", []) if isinstance(body, dict) else [])
    if r.status_code >= 400:
        raise ApiError(r.status_code, body.get("error", "upstream"), body.get("message", str(body)))
    return body
