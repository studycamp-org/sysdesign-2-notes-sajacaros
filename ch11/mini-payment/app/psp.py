"""가짜 PSP. 우리 시스템 밖에 있는 결제 대행사 역할이라 자기 기록(메모리)을 따로 가진다."""
import asyncio

from fastapi import Body, FastAPI, Header, HTTPException

app = FastAPI()
CHARGES: dict[str, dict] = {}     # 논스(payment_order_id) → 승인 기록


@app.post("/charges")
async def charge(b: dict = Body(...), idempotency_key: str = Header(...), x_demo_fault: str = Header("none")):
    old = CHARGES.get(idempotency_key)
    if old:                       # 이미 본 키: 다시 결제하지 않고 이전 결과를 돌려준다
        if old["amount"] != b["amount"]:
            raise HTTPException(422, "같은 멱등 키에 다른 금액")
        return {**old, "replayed": True}
    await asyncio.sleep(0.08)     # 카드사 승인 시간 흉내
    declined = b["token"] == "tok_declined"
    c = {"id": f"ch_{len(CHARGES) + 1:05d}", "amount": b["amount"], "status": "declined" if declined else "succeeded"}
    c = CHARGES.setdefault(idempotency_key, c)
    if x_demo_fault == "psp_lost":
        await asyncio.sleep(3)    # 승인은 끝났는데 응답이 안 돌아간다. 호출한 쪽은 먼저 타임아웃
    return {**c, "replayed": False}


@app.get("/settlement")
async def settlement():
    """정산 파일. 돈이 실제로 빠져나간 거래만 담는다."""
    return {k: c["amount"] for k, c in CHARGES.items() if c["status"] == "succeeded"}


@app.post("/refunds/{nonce}")
async def refund(nonce: str):
    if CHARGES.get(nonce, {}).get("status") != "succeeded":
        raise HTTPException(404, "취소할 승인이 없음")
    CHARGES[nonce]["status"] = "refunded"
    return CHARGES[nonce]


@app.post("/reset")
async def reset():
    CHARGES.clear()
    return {}
