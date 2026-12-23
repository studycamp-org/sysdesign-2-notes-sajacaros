#!/usr/bin/env python3
"""실행 중인 데모를 처음부터 끝까지 확인한다. 데이터를 초기화하므로 주의.  python3 smoke.py"""
import json
import time
import urllib.error
import urllib.request

BASE = "http://localhost:8011"
bad = 0


def call(method, path, body=None):
    req = urllib.request.Request(BASE + path, method=method, data=None if body is None else json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, json.load(r)
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def check(name, ok, detail=""):
    global bad
    bad += not ok
    print("통과" if ok else "실패", name, "" if ok else detail, flush=True)


def until(fn, sec=40):
    end = time.time() + sec
    while time.time() < end:
        if fn():
            return True
        time.sleep(0.15)
    return False


def pay(store, cid, amount="5000", fault="none"):
    return call("POST", "/v1/payments", {"checkout_id": cid, "store": store, "fault": fault, "payment_orders": [
        {"seller_account": "book", "amount": amount, "currency": "KRW"}]})


def order(cid):
    return call("GET", f"/v1/payments/{cid}-1")[1]


def issues(store):
    return [i["kind"] for i in call("POST", f"/api/reconcile/{store}")[1]["issues"]]


t0 = time.time()
assert until(lambda: call("POST", "/api/reset")[0] == 200), "초기화 실패"

# 1) 장애 여섯 가지 × 저장소 세 가지
for fault in ("none", "double", "declined", "psp_lost", "mid_crash", "ledger_lost"):
    call("POST", "/api/compare", {"fault": fault})
    until(lambda: not call("GET", "/api/state/chain")[1]["compare"]["running"])
    rows = {r["store"]: r for r in call("GET", "/api/state/chain")[1]["compare"]["rows"]}
    want = 0 if fault == "declined" else 30000
    for s in ("split", "onetx", "chain"):
        r = rows.get(s, {})
        expect = {"paid": want, "ledger": want, "wallet": 48000 if (s, fault) == ("split", "ledger_lost") else want}
        check(f"{fault:12}{s:6} 재시도 {r.get('retries')} · 어긋남 {r.get('gap')}초 · 전체 {r.get('secs')}초",
              all(r.get(k) == v for k, v in expect.items()), r)
    if fault == "mid_crash":
        check("mid_crash 는 split 만 잠깐 어긋난다", rows["split"]["gap"] > 0.5 and rows["onetx"]["gap"] == rows["chain"]["gap"] == 0, rows)

check("대조: split 지갑만 틀림", issues("split") == ["wallet"], issues("split"))
check("대조: onetx·chain 문제 없음", issues("onetx") == issues("chain") == [])
call("POST", "/api/fix/split")
check("고친 뒤 split 정상", issues("split") == [])

# 화면의 테스트 네 가지: 끝났을 때 (PSP, 원장, 지갑)
WANT = {"normal": {"split": (18000,) * 3, "onetx": (18000,) * 3, "chain": (18000,) * 3},
        "lost": {"split": (18000, 18000, 36000), "onetx": (18000,) * 3, "chain": (18000,) * 3},
        "tamper": {"split": (18000, 18000, 1018000), "onetx": (18000, 18000, 1018000), "chain": (18000,) * 3},
        "cancel": {"split": (0, 0, 0), "onetx": (0, 0, 0), "chain": (0, 0, 0)}}
for name, want in WANT.items():
    until(lambda: call("POST", f"/api/demo/{name}")[0] == 200)
    until(lambda: not call("GET", "/api/demo")[1]["running"])
    d = call("GET", "/api/demo")[1]
    got = {s: (c["paid"], c["ledger"], c["wallet"]) for s, c in d["cols"].items()}
    check(f"화면 테스트 {name}", d["step"] == 3 and not d["error"] and got == want, d)
until(lambda: call("POST", "/api/reset")[0] == 200)

# 2) 입력 검사와 멱등 키
check("같은 키 다른 금액은 422", pay("chain", "dup")[0] == 202 and pay("chain", "dup", "9999")[0] == 422)
check("같은 키 같은 내용은 replayed", pay("chain", "dup")[1].get("replayed") is True)
check("금액이 숫자형이면 400", pay("chain", "bad1", 5000)[0] == 400)
check("금액 0 은 400", pay("chain", "bad2", "0")[0] == 400)

# 3) 잔액 조작, PSP 취소 → 대조 → 역분개
until(lambda: order("dup")["ledger_state"] == "DONE")
check("잔액 조작: DB 는 통과", call("POST", "/api/tamper/onetx")[1]["changed"] is True)
check("잔액 조작: 체인은 취소됨", call("POST", "/api/tamper/chain")[1]["changed"] is False)
check("대조가 DB 조작을 찾음", issues("onetx") == ["wallet"] and issues("chain") == [])
call("POST", "/api/fix/onetx")
for s in ("split", "onetx", "chain"):
    pay(s, "cb" + s)
    until(lambda: order("cb" + s)["ledger_state"] == "DONE")
    call("POST", f"/api/chargeback/{s}")
    found = issues(s)
    call("POST", f"/api/fix/{s}")
    check(f"PSP 취소 {s}: 대조가 찾고 역분개로 맞춤", found == ["ledger_only"] and issues(s) == [], found)

# 4) 원장 장애 → DLQ → 복구
call("POST", "/api/settings", {"down": True})
for s in ("split", "onetx", "chain"):
    pay(s, "dn" + s)
until(lambda: all(order("dn" + s)["ledger_state"] == "DLQ" for s in ("split", "onetx", "chain")))
found = [issues(s) for s in ("split", "onetx", "chain")]
check("원장 장애: DLQ 로 가고 대조가 찾음", found == [["psp_only"]] * 3, found)
call("POST", "/api/settings", {"down": False})
for s in ("split", "onetx", "chain"):
    call("POST", f"/api/fix/{s}")
    check(f"복구 뒤 {s} 정상", until(lambda: order("dn" + s)["ledger_state"] == "DONE") and issues(s) == [])

# 5) 한꺼번에 30건, 블록 간격
call("POST", "/api/settings", {"interval": 0.4})
call("POST", "/api/burst/chain")
idle = lambda: (lambda r: r["in_flight"] == 0 and r["issues"] == [])(call("POST", "/api/reconcile/chain")[1])
check("0.4초 블록에서 30건 모두 기록", until(idle))
call("POST", "/api/settings", {"interval": 12})
time.sleep(0.3)
pay("chain", "slow", fault="ledger_lost")
check("12초 블록: 처리 중에는 문제로 안 잡음", issues("chain") == [])
check("12초 블록 + 응답 유실에도 한 번만 기록", until(lambda: order("slow")["ledger_state"] == "DONE") and issues("chain") == [], order("slow"))
call("POST", "/api/settings", {"interval": 0})

print(f"\n{'모두 통과' if not bad else f'{bad}개 실패'} · {time.time() - t0:.0f}초")
raise SystemExit(bool(bad))
