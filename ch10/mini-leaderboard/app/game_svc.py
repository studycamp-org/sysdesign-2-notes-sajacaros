"""게임 서비스 (공개).

- 중계 화면(static/index.html)을 내준다.
- 경기 결과는 게임 서비스가 판정하고, 이겼을 때만 순위표 서비스에 점수를 올린다.
  클라이언트가 점수를 직접 올리는 API 는 없다 (교재 2단계 「클라이언트가 점수를 직접 올리면 안 되는 이유」).
- 에이전트 시뮬레이터: 이름 있는 에이전트 24명과 봇 150명이 쉬지 않고 경기한다.
"""
import asyncio
import collections
import random
import time
import uuid

from fastapi import Body, Request
from fastapi.responses import FileResponse

from catalog import AGENTS, BOT_POOL, YOU
from common import ApiError, R1, call, cfg, make_app, note, trace, trace_start

app = make_app("game")

AG = {uid: {"uid": uid, "name": name, "color": color, "skill": skill, "state": "대기", "started": 0.0,
            "dur": 0.0, "last": [], "wins": 0, "matches": 0, "result_at": 0.0}
      for uid, name, color, skill in AGENTS}
EVENTS: collections.deque = collections.deque(maxlen=60)
WRITES: collections.deque = collections.deque(maxlen=5000)   # (시각, 전체 ms, point ms, redis ms, upsert ms, 성공)
MATCHES: collections.deque = collections.deque(maxlen=5000)  # 경기 끝난 시각
SIM = {"speed": 1.0, "paused": False, "players": 100_000, "why": ""}
LAST = {"agent_trace": [], "agent": "", "you_match": None}


def _split(tr: list) -> tuple[float, float, float]:
    """추적에서 point INSERT · Redis · RDB UPSERT 시간을 뽑는다."""
    point = sum(e.get("ms", 0) for e in tr if e["kind"] == "sql" and "point_history" in e["text"])
    red = sum(e.get("ms", 0) for e in tr if e["kind"] == "redis")
    ups = sum(e.get("ms", 0) for e in tr if e["kind"] == "sql" and "INTO leaderboard" in e["text"])
    return point, red, ups


async def report_win(uid: str, match_id: str | None = None) -> dict:
    """이긴 경기를 순위표 서비스에 올린다. 추적은 호출한 쪽 contextvar 에 쌓인다."""
    match_id = match_id or str(uuid.uuid4())
    note("note", f"경기 판정 (게임 서비스): {uid} 승리 · match_id {match_id[:8]}…")
    t0 = time.perf_counter()
    try:
        res = await call("POST", "leaderboard", "/v1/scores", json={"user_id": uid, "match_id": match_id})
        ok = True
    except ApiError:
        res, ok = {}, False
        raise
    finally:
        p, r, u = _split(trace())
        WRITES.append((time.time(), (time.perf_counter() - t0) * 1000, p, r, u, ok))
    return res


async def agent_loop(a: dict):
    await asyncio.sleep(random.random() * 3)
    while True:
        if SIM["paused"] or SIM["speed"] == 0:
            a["state"] = "대기"
            await asyncio.sleep(0.4)
            continue
        sp = SIM["speed"]
        a.update(state="경기 중", started=time.time(), dur=random.uniform(2.5, 6.0) / sp)
        await asyncio.sleep(a["dur"])
        win = random.random() < a["skill"]
        a["matches"] += 1
        a["last"] = (a["last"] + [win])[-5:]
        MATCHES.append(time.time())
        score = None
        if win:
            a["wins"] += 1
            trace_start()
            try:
                score = (await report_win(a["uid"])).get("score")
                LAST["agent_trace"], LAST["agent"] = list(trace()), a["name"]
            except Exception as e:  # noqa — 장애 실험 중에는 실패가 정상이다
                EVENTS.append({"t": time.time(), "kind": "error", "uid": a["uid"], "text": str(e)[:80]})
        a.update(state="승리" if win else "패배", result_at=time.time())
        if win and score is not None:
            EVENTS.append({"t": time.time(), "kind": "win", "uid": a["uid"], "score": score})
        await asyncio.sleep(random.uniform(0.8, 2.0) / sp)


async def bot_loop():
    await asyncio.sleep(random.random() * 4)
    while True:
        if SIM["paused"] or SIM["speed"] == 0:
            await asyncio.sleep(0.4)
            continue
        await asyncio.sleep(random.uniform(2.5, 6.0) / SIM["speed"])
        MATCHES.append(time.time())
        if random.random() < 0.5:
            uid = f"bot{random.randint(1, max(1, SIM['players'])):07d}"
            trace_start()
            try:
                await report_win(uid)
            except Exception:
                pass
        await asyncio.sleep(random.uniform(0.8, 2.0) / SIM["speed"])


async def watcher():
    """설정·작업 상태를 1초마다 읽어 시뮬레이터에 반영한다."""
    while True:
        try:
            c = await cfg()
            job = await R1.hgetall("job")
            SIM["speed"] = float(c["speed"])
            SIM["players"] = int(c["players"]) or SIM["players"]
            running = job.get("state") == "running"
            SIM["paused"] = running
            SIM["why"] = f"{job.get('name', '작업')} 중 — 경기 일시 정지" if running else ""
        except Exception as e:  # noqa
            print("watcher:", e, flush=True)
        await asyncio.sleep(1)


@app.on_event("startup")
async def startup():
    asyncio.create_task(watcher())
    for a in AG.values():
        asyncio.create_task(agent_loop(a))
    for _ in range(BOT_POOL):
        asyncio.create_task(bot_loop())


# ── 화면용 API ──────────────────────────────────────────────────────────
def _stats() -> dict:
    now = time.time()
    w = [x for x in WRITES if now - x[0] <= 10 and x[5]]
    errs = sum(1 for x in WRITES if now - x[0] <= 10 and not x[5])
    m = sum(1 for t in MATCHES if now - t <= 10)
    avg = (lambda i: round(sum(x[i] for x in w) / len(w), 2) if w else None)
    return {"matches_ps": round(m / 10, 1), "wins_ps": round(len(w) / 10, 1), "errors_10s": errs,
            "write_ms": avg(1), "point_ms": avg(2), "redis_ms": avg(3), "upsert_ms": avg(4)}


@app.get("/api/live")
async def live(engine: str = "redis"):
    out = {"now": time.time(), "engine": engine, "sim": SIM, "stats": _stats(),
           "agents": {u: {k: v for k, v in a.items()} for u, a in AG.items()},
           "you": {"uid": YOU[0], "name": YOU[1]},
           "events": list(EVENTS)[-25:]}
    try:
        t = await call("GET", "leaderboard", f"/v1/scores?engine={engine}&n=10", quiet=True)
        out["tower"] = {"items": t["items"], "ms": t["ms"], "total": t["total"], "tie": t["tie"],
                        "month": t["month"]}
    except ApiError as e:
        out["tower"] = {"items": [], "error": e.message}
    out["cfg"] = await cfg()
    out["job"] = await R1.hgetall("job")
    return out


@app.get("/api/me")
async def me(engine: str = "redis"):
    """내 순위는 타워와 따로 읽는다. PostgreSQL 로 읽으면 수 초가 걸려 중계가 멈추기 때문이다."""
    t0 = time.perf_counter()
    try:
        m = await call("GET", "leaderboard", f"/v1/scores/{YOU[0]}?engine={engine}", quiet=True)
        return {"me": m["me"], "near": m["near"], "ms": m["ms"]}
    except ApiError as e:
        return {"error": e.message, "ms": round((time.perf_counter() - t0) * 1000, 1)}


@app.post("/api/play")
async def play(body: dict = Body(default={})):
    """「나」의 경기 한 판. 흐름 탭에 쓰기 → 읽기 경로가 모두 남는다."""
    engine = body.get("engine", "redis")
    win = random.random() < 0.5
    res = {"win": win}
    if win:
        mid = str(uuid.uuid4())
        LAST["you_match"] = mid
        res["score"] = (await report_win(YOU[0], mid)).get("score")
    else:
        note("note", "경기 판정 (게임 서비스): 패배 → 순위표 서비스를 부르지 않는다")
    note("note", "화면 갱신: 내 순위와 위아래 4명을 읽는다")
    m = await call("GET", "leaderboard", f"/v1/scores/{YOU[0]}?engine={engine}")
    res["me"] = m["me"]
    return {**res, "trace": trace()}


@app.post("/api/replay")
async def replay():
    """방금 이긴 경기 결과를 한 번 더 보낸다 (재시도·중복 전송 흉내). match_id 가 같아 점수는 그대로다."""
    if not LAST["you_match"]:
        raise ApiError(400, "no_match", "먼저 「경기하기」로 한 판 이기세요")
    note("note", "같은 경기 결과를 다시 보냄 (네트워크 재시도 흉내)")
    res = await report_win(YOU[0], LAST["you_match"])
    return {"dup": res.get("dup", False), "trace": trace()}


@app.get("/api/agent-trace")
async def agent_trace():
    return {"agent": LAST["agent"], "trace": LAST["agent_trace"]}


@app.post("/api/speed")
async def speed(body: dict = Body(...)):
    v = str(body.get("speed", "1"))
    if v not in ("0", "1", "3"):
        raise ApiError(400, "bad_speed", "0 | 1 | 3")
    await R1.hset("cfg", "speed", v)
    SIM["speed"] = float(v)
    return {"ok": True}


# 운영 API 는 순위표 서비스로 그대로 넘긴다 (실제로는 내부망에서만 열린다)
@app.api_route("/api/admin/{path}", methods=["GET", "POST"])
async def admin(path: str, request: Request):
    kw = {"json": await request.json()} if request.method == "POST" and await request.body() else {}
    res = await call(request.method, "leaderboard", f"/admin/{path}", quiet=True, **kw)
    if path == "crash":
        EVENTS.append({"t": time.time(), "kind": "sys", "text": "Redis 장애 — 순위표가 메모리에서 사라졌다"})
    if path == "recover":
        EVENTS.append({"t": time.time(), "kind": "sys", "text": "복구 시작 — point 기록에서 순위표를 다시 만든다"})
    return res


@app.get("/")
async def index():
    return FileResponse("static/index.html", headers={"Cache-Control": "no-store"})
