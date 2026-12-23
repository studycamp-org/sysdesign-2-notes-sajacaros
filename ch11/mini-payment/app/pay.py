"""결제 서비스. 결제 API, 재시도 작업, 대조, 화면.

주문 하나의 길:  접수 → PSP 승인 → 원장·지갑 기록 → 끝
각 단계는 실패하면 1·2·4초 뒤 같은 키로 다시 하고, 4번 실패하면 DLQ 로 보낸다.
진행 상태가 모두 DB 에 있어서 이 서버가 죽었다 살아나도 하던 주문을 이어서 처리한다.
"""
import asyncio
import hashlib
import json
import os
import time
import traceback
import uuid
from contextlib import asynccontextmanager

import asyncpg
import httpx
from fastapi import Body, FastAPI, HTTPException
from fastapi.responses import FileResponse, PlainTextResponse

from stores import DSN, Chain, Crash, Down, OneTx, Split

MAX_TRY = 4
FAULTS = {"none", "psp_lost", "mid_crash", "ledger_lost", "declined", "double"}
SELLERS = {"book": "모퉁이 책방", "coffee": "골목 로스터", "pencil": "연필 가게"}
ST: dict = {}
db: asyncpg.Pool = None
psp: httpx.AsyncClient = None
busy: set[str] = set()
tasks: set[asyncio.Task] = set()
seen_at = 0.0                       # 화면이 마지막으로 상태를 읽은 시각
DEMO = {"running": False, "id": None, "step": 0, "error": None, "frames": []}
COMPARE = {"running": False, "fault": None, "rows": []}


def spawn(coro):
    t = asyncio.create_task(coro)
    tasks.add(t)
    t.add_done_callback(tasks.discard)
    return t


@asynccontextmanager
async def life(_):
    global db, psp
    db = await asyncpg.create_pool(DSN, min_size=2, max_size=20)
    psp = httpx.AsyncClient(base_url=os.environ["PSP_URL"], timeout=1.0)
    await db.execute("CREATE TABLE IF NOT EXISTS setting (k text PRIMARY KEY, v text)")
    chain = Chain()
    ST.update(split=Split("split", db), onetx=OneTx("onetx", db), chain=chain)
    await deploy(await db.fetchval("SELECT v FROM setting WHERE k = 'contract'"))
    for f in (worker, miner):
        spawn(f())
    yield
    for t in list(tasks):
        t.cancel()


app = FastAPI(lifespan=life)


async def deploy(saved=None):
    addr = await ST["chain"].attach(saved)
    await db.execute("INSERT INTO setting VALUES ('contract', $1) ON CONFLICT (k) DO UPDATE SET v = $1", addr)


# ── 결제 접수 ─────────────────────────────────────────────────────────────
async def create_payment(checkout_id: str, orders: list, store: str, fault: str) -> dict:
    fp = hashlib.sha256(json.dumps([orders, store], sort_keys=True).encode()).hexdigest()
    token = "tok_declined" if fault == "declined" else "tok_visa"
    async with db.acquire() as c, c.transaction():
        new = await c.fetchval("""INSERT INTO payment_event (checkout_id, store, fingerprint) VALUES ($1, $2, $3)
            ON CONFLICT DO NOTHING RETURNING true""", checkout_id, store, fp)
        if new:
            for i, o in enumerate(orders, 1):
                oid = f"{checkout_id}-{i}"
                # 장애는 첫 주문에만 넣는다
                f = fault if i == 1 and fault in ("psp_lost", "mid_crash", "ledger_lost") else "none"
                await c.execute("""INSERT INTO payment_order
                    (payment_order_id, checkout_id, store, seller_account, amount, currency, card_token, fault)
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8)""",
                                oid, checkout_id, store, o["seller_account"], o["amount"], o["currency"], token, f)
                await c.execute("INSERT INTO order_log (payment_order_id, who, level, text) VALUES ($1, '결제', 'ok', $2)",
                                oid, f"접수 · {int(o['amount']):,}원 · 결제 이벤트와 주문을 DB 에 저장")
    if not new:
        old = await db.fetchval("SELECT fingerprint FROM payment_event WHERE checkout_id = $1", checkout_id)
        if old != fp:
            raise HTTPException(422, "같은 checkout_id 인데 내용이 다릅니다")
        await log(f"{checkout_id}-1", "결제", "info", "같은 checkout_id 가 또 옴. 새로 결제하지 않고 지금 상태를 돌려줌")
    return {"checkout_id": checkout_id, "replayed": not new, "payment_orders": await orders_of(checkout_id)}


async def orders_of(cid):
    return [dict(r) for r in await db.fetch("""SELECT payment_order_id, payment_order_status, ledger_state
        FROM payment_order WHERE checkout_id = $1 ORDER BY 1""", cid)]


@app.post("/v1/payments", status_code=202)
async def post_payment(b: dict = Body(...)):
    orders, store, fault = b.get("payment_orders"), b.get("store", "chain"), b.get("fault", "none")
    cid = b.get("checkout_id")
    if not isinstance(cid, str) or not cid.isascii() or not 1 <= len(cid) <= 24:
        raise HTTPException(400, "checkout_id 는 영문·숫자 24자 이하 문자열")
    if store not in ST or fault not in FAULTS or not isinstance(orders, list) or not 1 <= len(orders) <= 9:
        raise HTTPException(400, "store, fault, payment_orders 를 확인하세요")
    for o in orders:
        a = o.get("amount") if isinstance(o, dict) else None
        if not isinstance(a, str) or not (a.isascii() and a.isdigit()) or not 0 < int(a) < 10**12:
            raise HTTPException(400, "amount 는 0보다 큰 정수 문자열 (원 단위)")
        if o.get("seller_account") not in SELLERS or o.get("currency") != "KRW":
            raise HTTPException(400, "seller_account 또는 currency 를 확인하세요")
    return await create_payment(cid, orders, store, fault)


@app.get("/v1/payments/{oid}")
async def get_payment(oid: str):
    r = await db.fetchrow("SELECT * FROM payment_order WHERE payment_order_id = $1", oid)
    if not r:
        raise HTTPException(404, "없는 주문")
    logs = await db.fetch("SELECT at, who, level, text FROM order_log WHERE payment_order_id = $1 ORDER BY id", oid)
    return {**dict(r), "log": [dict(x) for x in logs]}


# ── 주문 처리 (재시도 큐) ─────────────────────────────────────────────────
async def log(oid, who, level, text):
    await db.execute("INSERT INTO order_log (payment_order_id, who, level, text) VALUES ($1, $2, $3, $4)", oid, who, level, text)


async def upd(oid, **kv):
    sets = ", ".join(f"{k} = ${i}" for i, k in enumerate(kv, 2))
    await db.execute(f"UPDATE payment_order SET {sets} WHERE payment_order_id = $1", oid, *kv.values())


async def failed(o, who, err: Exception):
    oid, n = o["payment_order_id"], o["attempts"] + 1
    msg = str(err) or type(err).__name__
    if n >= MAX_TRY:
        await upd(oid, attempts=n, ledger_state="DLQ", last_error=msg)
        await log(oid, "DLQ", "bad", f"{n}번 실패해 DLQ 로 보냄: {msg}")
        return
    wait = 2 ** (n - 1)
    await db.execute("""UPDATE payment_order SET attempts = $2, last_error = $3, next_try_at = now() + $4 * interval '1 second',
        ledger_state = CASE WHEN payment_order_status = 'SUCCESS' THEN 'RETRY' ELSE ledger_state END
        WHERE payment_order_id = $1""", oid, n, msg, float(wait))
    await log(oid, who, "bad", f"{msg} → {wait}초 뒤 재시도")


async def process(o):
    oid = o["payment_order_id"]

    async def olog(who, level, text):
        await log(oid, who, level, text)

    async def flag(k, v=True):
        await upd(oid, **({"tx_hash": v, "ledger_state": "SUBMITTED"} if k == "tx_hash" else {k: v}))

    fault = o["fault"]
    if o["payment_order_status"] != "SUCCESS":
        await upd(oid, payment_order_status="EXECUTING")
        if fault == "psp_lost":
            await upd(oid, fault="none")
        try:
            r = await psp.post("/charges", json={"amount": o["amount"], "currency": o["currency"], "token": o["card_token"]},
                               headers={"Idempotency-Key": oid, "X-Demo-Fault": fault})
            r.raise_for_status()
        except httpx.TimeoutException:
            return await failed(o, "PSP", Crash("응답 없음(타임아웃). 결제됐는지 알 수 없다"))
        except httpx.HTTPError as e:
            return await failed(o, "PSP", e)
        res = r.json()
        if res["status"] != "succeeded":
            await upd(oid, payment_order_status="FAILED", last_error="카드 거절")
            return await olog("PSP", "bad", "카드 거절. 다시 해도 같은 결과라 재시도하지 않음")
        await olog("PSP", "ok", f"승인 {res['id']}" + (" · 이미 본 멱등 키라 이전 결과를 돌려줌" if res["replayed"] else ""))
        await upd(oid, payment_order_status="SUCCESS", ledger_state="WAIT", attempts=0)
        o = {**o, "attempts": 0}

    if fault in ("mid_crash", "ledger_lost"):
        await upd(oid, fault="none")
    try:
        out = await ST[o["store"]].record(o, fault, olog, flag)
    except Exception as e:  # noqa — 어떤 실패든 재시도 큐로 간다
        if not isinstance(e, (Crash, OSError)):
            traceback.print_exc()
        text = "원장 저장소에 연결할 수 없음" if isinstance(e, OSError) else str(e)
        return await failed(o, "원장", Crash(text))
    await db.execute("""UPDATE payment_order SET ledger_state = 'DONE', wallet_updated = true, ledger_updated = true,
        last_error = NULL, done_at = clock_timestamp(), tx_hash = coalesce($2, tx_hash), block_no = $3
        WHERE payment_order_id = $1""", oid, out.get("tx_hash"), out.get("block_no"))
    await db.execute("""UPDATE payment_event e SET is_payment_done = true WHERE checkout_id = $1 AND NOT EXISTS
        (SELECT 1 FROM payment_order WHERE checkout_id = $1 AND ledger_state <> 'DONE')""", o["checkout_id"])


OPEN = """(payment_order_status IN ('NOT_STARTED', 'EXECUTING') AND ledger_state = 'NONE'
           OR ledger_state IN ('WAIT', 'SUBMITTED', 'RETRY'))"""


async def worker():
    async def run(o):
        try:
            await process(o)
        except Exception:
            traceback.print_exc()
        finally:
            busy.discard(o["payment_order_id"])

    while True:
        try:
            rows = await db.fetch(f"SELECT * FROM payment_order WHERE {OPEN} AND next_try_at <= now() ORDER BY created_at LIMIT 50")
            for r in rows:
                if r["payment_order_id"] not in busy and len(busy) < 40:
                    busy.add(r["payment_order_id"])
                    spawn(run(dict(r)))
        except Exception:
            traceback.print_exc()
        await asyncio.sleep(0.1)


async def miner():
    """블록 간격을 정해 두었을 때 그 간격으로 블록을 만든다. 아무도 안 보고 할 일도 없으면 쉰다."""
    while True:
        try:
            if busy or time.time() - seen_at < 30:
                await ST["chain"].mine_if_due()
        except Exception:
            traceback.print_exc()
        await asyncio.sleep(0.1)


# ── 대조 ──────────────────────────────────────────────────────────────────
async def reconcile(store: str) -> dict:
    """PSP 정산 파일 ↔ 원장 ↔ 지갑을 비교한다."""
    # 처리 중인 주문을 먼저 적어 둔다. 비교하는 사이 끝나도 잘못 잡지 않는다
    orders = {r["payment_order_id"]: r for r in await db.fetch(
        f"SELECT payment_order_id, seller_account, {OPEN} AS open FROM payment_order WHERE store = $1", store)}
    settle = (await psp.get("/settlement")).json()
    snap = await ST[store].snapshot()
    net: dict[str, int] = {}
    by_seller: dict[str, int] = {}
    for e in snap["entries"]:
        if e["account"] != "buyer":
            net[e["order"]] = net.get(e["order"], 0) + e["credit"] - e["debit"]
            by_seller[e["account"]] = by_seller.get(e["account"], 0) + e["credit"] - e["debit"]
    issues = []
    for oid, o in orders.items():
        if o["open"]:
            continue
        p, l = int(settle.get(oid, 0)), net.get(oid, 0)
        if p != l:
            kind = "psp_only" if l == 0 else "ledger_only" if p == 0 else "amount"
            issues.append({"kind": kind, "order": oid, "psp": p, "ledger": l})
    for s in sorted(set(by_seller) | set(snap["wallet"])):
        w, l = snap["wallet"].get(s, 0), by_seller.get(s, 0)
        if w != l:
            issues.append({"kind": "wallet", "seller": s, "wallet": w, "ledger": l})
    return {"store": store, "checked": sum(not o["open"] for o in orders.values()), "in_flight": sum(o["open"] for o in orders.values()),
            "issues": issues, "debit": sum(e["debit"] for e in snap["entries"]), "credit": sum(e["credit"] for e in snap["entries"])}


def need_store(store):
    if store not in ST:
        raise HTTPException(400, "store 를 확인하세요")
    return store


@app.post("/api/reconcile/{store}")
async def api_reconcile(store: str):
    return await reconcile(need_store(store))


@app.post("/api/fix/{store}")
async def api_fix(store: str):
    """대조에서 찾은 문제를 종류에 맞게 고친다."""
    done = []
    for i in (await reconcile(need_store(store)))["issues"]:
        if i["kind"] == "psp_only":
            await upd(i["order"], ledger_state="WAIT", attempts=0)
            await log(i["order"], "대조", "info", "PSP 에만 있는 결제. 원장 기록을 다시 시도")
            done.append(f"{i['order']}: 원장에 다시 기록")
        elif i["kind"] == "ledger_only":
            await ST[store].reverse(i["order"])
            await upd(i["order"], ledger_state="REVERSED")
            await log(i["order"], "대조", "info", "PSP 에서 취소된 결제. 반대 분개를 덧붙임")
            done.append(f"{i['order']}: 반대 분개 추가")
        elif i["kind"] == "wallet":
            await ST[store].fix_wallet(i["seller"], i["ledger"])
            done.append(f"{SELLERS.get(i['seller'], i['seller'])}: 지갑을 원장 합계로 맞춤")
        else:
            done.append(f"{i['order']}: 금액이 달라 사람이 확인해야 함")
    return {"done": done}


# ── 실험 ──────────────────────────────────────────────────────────────────
@app.post("/api/settings")
async def settings(b: dict = Body(...)):
    if "interval" in b:
        if b["interval"] not in (0, 0.4, 12):
            raise HTTPException(400, "interval 은 0, 0.4, 12 중 하나")
        await ST["chain"].set_interval(b["interval"])
    if "down" in b:
        Down.on = bool(b["down"])
    return {"interval": ST["chain"].interval, "down": Down.on}


@app.post("/api/tamper/{store}")
async def api_tamper(store: str):
    ok, text = await ST[need_store(store)].tamper("book", 1_000_000)
    return {"changed": ok, "text": text}


@app.post("/api/chargeback/{store}")
async def chargeback(store: str):
    oid = await db.fetchval("""SELECT payment_order_id FROM payment_order WHERE store = $1 AND ledger_state = 'DONE'
        ORDER BY created_at DESC LIMIT 1""", need_store(store))
    if not oid:
        raise HTTPException(409, "이 저장소에 끝난 결제가 없습니다. 먼저 결제해 보세요")
    r = await psp.post(f"/refunds/{oid}")
    if r.status_code != 200:
        raise HTTPException(409, "이미 PSP 에서 취소된 결제입니다. 대조를 먼저 돌리세요")
    await log(oid, "PSP", "bad", "PSP 쪽에서 결제가 취소됨. 우리 시스템은 아직 모른다")
    return {"order": oid}


@app.post("/api/burst/{store}")
async def burst(store: str):
    need_store(store)
    s = list(SELLERS)
    for i in range(30):
        await create_payment("b" + uuid.uuid4().hex[:8],
                             [{"seller_account": s[i % 3], "amount": str(1000 * (i % 9 + 1)), "currency": "KRW"}], store, "none")
    return {"count": 30}


CART = [{"seller_account": "book", "amount": "18000", "currency": "KRW"},
        {"seller_account": "coffee", "amount": "12000", "currency": "KRW"}]


async def compare_one(store: str, fault: str) -> dict:
    """장애 하나를 한 저장소에 넣고, 끝날 때까지 지갑과 원장이 어긋나 있던 시간을 잰다."""
    async def totals():
        s = await ST[store].snapshot()
        return sum(s["wallet"].values()), sum(e["credit"] - e["debit"] for e in s["entries"] if e["account"] != "buyer")

    w0, l0 = await totals()
    cid, t0, last, gap = "c" + uuid.uuid4().hex[:8], time.time(), time.time(), 0.0
    await asyncio.gather(*(create_payment(cid, CART, store, fault) for _ in range(2 if fault == "double" else 1)))
    while True:
        await asyncio.sleep(0.1)
        w, l = await totals()
        now = time.time()
        if w - w0 != l - l0:
            gap += now - last
        last = now
        left = await db.fetchval(f"SELECT count(*) FROM payment_order WHERE checkout_id = $1 AND {OPEN}", cid)
        if not left or now - t0 > 90:
            break
    w, l = await totals()
    settle = (await psp.get("/settlement")).json()
    paid = sum(int(v) for k, v in settle.items() if k.startswith(cid + "-"))
    fails = await db.fetchval("""SELECT count(*) FROM order_log WHERE payment_order_id LIKE $1 || '-%' AND level = 'bad'
        AND text LIKE '%재시도'""", cid)
    return {"store": store, "paid": paid, "wallet": w - w0, "ledger": l - l0, "retries": fails,
            "gap": round(gap, 1), "secs": round(now - t0, 1), "ok": not left and paid == w - w0 == l - l0}


@app.post("/api/compare")
async def api_compare(b: dict = Body(...)):
    fault = b.get("fault")
    if fault not in FAULTS:
        raise HTTPException(400, "fault 를 확인하세요")
    if COMPARE["running"] or DEMO["running"]:
        raise HTTPException(409, "비교가 이미 돌고 있습니다")
    if Down.on:
        raise HTTPException(409, "원장 장애를 먼저 끄세요")
    if await db.fetchval(f"SELECT count(*) FROM payment_order WHERE {OPEN}"):
        raise HTTPException(409, "처리 중인 결제가 끝난 뒤 다시 누르세요")
    COMPARE.update(running=True, fault=fault, rows=[], error=None)

    async def run():
        try:
            COMPARE["rows"] = await asyncio.gather(*(compare_one(s, fault) for s in ST))
        except Exception as e:  # noqa
            traceback.print_exc()
            COMPARE["error"] = str(e)
        finally:
            COMPARE["running"] = False
    spawn(run())
    return {}


@app.post("/api/reset")
async def reset():
    if COMPARE["running"] or DEMO["running"] or busy:
        raise HTTPException(409, "처리 중인 결제가 끝난 뒤 다시 누르세요")
    await wipe()
    DEMO.update(id=None, step=0, error=None, frames=[])
    return {}


async def wipe():
    Down.on = False
    await db.execute("""TRUNCATE payment_order, payment_event, order_log, split.wallet, split.ledger,
        onetx.wallet, onetx.ledger""")
    await psp.post("/reset")
    ST["chain"].interval = 0.0
    await deploy()
    COMPARE.update(rows=[], fault=None)


# ── 화면의 테스트: 정상 결제 + 문제 상황 세 가지 ─────────────────────────────────────────────────
# 매번 빈 장부에서 시작해 18,000원짜리 주문 하나를 세 저장소에 똑같이 보낸다.
# 서버는 멈추지 않고 끝까지 처리하면서 중요한 순간마다 세 저장소의 실제 값을 찍어 둔다(frames).
# 화면은 그림의 데이터 흐름에 맞춰 이 값을 차례로 보여준다.
async def shot():
    DEMO["frames"].append(await measure())


async def demo_pay(fault="none"):
    for s in ST:
        await create_payment("t-" + s, [{"seller_account": "book", "amount": "18000", "currency": "KRW"}], s, fault)


async def demo_wait(cond: str):
    for _ in range(200):
        if await db.fetchval(f"SELECT count(*) FROM payment_order WHERE {cond}") == len(ST):
            return
        await asyncio.sleep(0.1)
    raise RuntimeError("결제가 제시간에 끝나지 않았습니다")


async def demo_normal():
    """아무 문제 없는 결제. 나머지 테스트의 기준."""
    await demo_pay()
    await demo_wait("ledger_state = 'DONE'")
    await shot()


async def demo_lost():
    """기록은 됐는데 응답이 사라져 같은 주문을 다시 기록한다."""
    await demo_pay("ledger_lost")
    await demo_wait("ledger_state = 'RETRY'")
    # 찍는 동안 재시도가 끼어들지 않게 조금 미룬다
    await db.execute("UPDATE payment_order SET next_try_at = now() + interval '2 seconds' WHERE ledger_state = 'RETRY'")
    await shot()
    await demo_wait("ledger_state = 'DONE'")
    await shot()


async def demo_tamper():
    """원장을 거치지 않고 지갑 잔액만 고친다."""
    await demo_normal()
    for s in ST.values():
        await s.tamper("book", 1_000_000)
    await shot()


async def demo_cancel():
    """PSP 쪽에서만 결제가 취소된다. 대조로 찾아 역분개한다."""
    await demo_normal()
    for s in ST:
        await chargeback(s)
    await shot()
    for s in ST:
        await api_fix(s)
    await shot()


DEMOS = {"normal": demo_normal, "lost": demo_lost, "tamper": demo_tamper, "cancel": demo_cancel}


@app.post("/api/demo/{name}")
async def start_demo(name: str):
    if name not in DEMOS:
        raise HTTPException(404, "없는 테스트")
    if DEMO["running"] or COMPARE["running"] or busy:
        raise HTTPException(409, "앞의 테스트가 끝난 뒤 다시 누르세요")
    DEMO.update(running=True, id=name, step=0, error=None, frames=[])

    async def run():
        try:
            await wipe()
            DEMO["step"] = 1
            await DEMOS[name]()
            DEMO["step"] = 3
        except Exception as e:  # noqa
            traceback.print_exc()
            DEMO["error"] = str(e)
        finally:
            DEMO["running"] = False
    spawn(run())
    return {}


async def measure() -> dict:
    """세 저장소의 지금 값과 이번 테스트에서 쌓인 블록."""
    settle = (await psp.get("/settlement")).json()
    snaps = await asyncio.gather(*(s.snapshot() for s in ST.values()))
    chain = await ST["chain"].recent_blocks()
    cols = {}
    for s, snap in zip(ST, snaps):
        cols[s] = {"paid": int(settle.get(f"t-{s}-1", 0)), "wallet": snap["wallet"].get("book", 0),
                   "ledger": sum(e["credit"] - e["debit"] for e in snap["entries"] if e["account"] == "book"),
                   "lines": sum(e["account"] == "book" for e in snap["entries"])}
    # 이번 테스트의 블록만: 테스트마다 컨트랙트를 새로 배포하므로 마지막 배포 뒤부터 보여준다
    start = max((b["n"] for b in chain["blocks"] if any(t["fn"] == "배포" for t in b["txs"])), default=0)
    return {"cols": cols, "blocks": [b for b in chain["blocks"] if b["n"] > start and b["txs"]]}


@app.get("/api/demo")
async def demo_state():
    """진행 상태, 순간마다 찍어 둔 값(frames), 지금 값."""
    global seen_at
    seen_at = time.time()
    demo = {**DEMO, "frames": list(DEMO["frames"])}
    return {**demo, **await measure()}


# ── 화면 ──────────────────────────────────────────────────────────────────
@app.get("/api/state/{store}")
async def state(store: str):
    global seen_at
    seen_at = time.time()
    snap, chain, orders, n = await asyncio.gather(
        ST[need_store(store)].snapshot(), ST["chain"].recent_blocks(),
        db.fetch("""SELECT payment_order_id, seller_account, amount, payment_order_status, ledger_state, attempts, last_error,
            tx_hash, block_no, extract(epoch FROM created_at)::float8 AS at,
            extract(epoch FROM coalesce(done_at, now()) - created_at)::float8 AS secs
            FROM payment_order WHERE store = $1 ORDER BY created_at DESC, payment_order_id DESC LIMIT 12""", store),
        db.fetchval("SELECT count(*) FROM payment_order WHERE store = $1", store))
    return {"wallet": snap["wallet"], "entries": snap["entries"][-10:][::-1], "entry_count": len(snap["entries"]),
            "debit": sum(e["debit"] for e in snap["entries"]), "credit": sum(e["credit"] for e in snap["entries"]),
            "orders": [dict(r) for r in orders], "order_count": n, "chain": chain,
            "interval": ST["chain"].interval, "down": Down.on, "compare": COMPARE}


@app.get("/contract", response_class=PlainTextResponse)
async def contract():
    return open("static/PaymentLedger.sol", encoding="utf-8").read()


@app.get("/")
async def index():
    return FileResponse("static/index.html", headers={"Cache-Control": "no-cache"})
