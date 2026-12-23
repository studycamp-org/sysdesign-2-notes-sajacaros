"""원장·지갑 저장소 세 가지. 모두 같은 함수를 가진다.

  record(order, fault, log)  결제 한 건을 지갑과 원장에 적는다
  reverse(order_id)          반대 분개를 덧붙인다
  snapshot()                 지갑 잔액, 원장 기록
  tamper(seller, amount)     원장을 거치지 않고 잔액만 고쳐 본다
"""
import asyncio
import json
import os
import time

import asyncpg
from web3 import AsyncHTTPProvider, AsyncWeb3
from web3.exceptions import ContractCustomError, TimeExhausted, TransactionNotFound

DSN = os.environ["DB_DSN"]
RPC = os.environ["RPC_URL"]


class Crash(Exception):
    """장애 주입: 서버가 죽거나 응답이 사라진 상황."""


class Down:
    """「원장 장애」 스위치. 켜면 쓰기가 닫힌 포트로 연결을 시도해 실제로 실패한다."""
    on = False


async def check_up():
    if Down.on:
        await asyncio.wait_for(asyncio.open_connection("127.0.0.1", 9), 1)


# ── PostgreSQL ────────────────────────────────────────────────────────────
class Pg:
    def __init__(self, schema: str, pool: asyncpg.Pool):
        self.s, self.pool = schema, pool

    async def _wallet(self, c, seller, amount):
        await c.execute(f"""INSERT INTO {self.s}.wallet VALUES ($1, $2)
            ON CONFLICT (seller) DO UPDATE SET balance = {self.s}.wallet.balance + EXCLUDED.balance""", seller, amount)

    async def _ledger(self, c, oid, seller, amount, reversal=False) -> bool:
        """차변·대변 두 줄. 이미 있으면 아무것도 안 하고 False."""
        d, k = (0, amount) if reversal else (amount, 0)
        r = await c.execute(f"""INSERT INTO {self.s}.ledger (payment_order_id, account, debit, credit, reversal)
            VALUES ($1, 'buyer', $3, $4, $5), ($1, $2, $4, $3, $5) ON CONFLICT DO NOTHING""",
                            oid, seller, d, k, reversal)
        return r != "INSERT 0 0"

    async def reverse(self, oid):
        async with self.pool.acquire() as c, c.transaction():
            r = await c.fetchrow(f"""SELECT account, credit FROM {self.s}.ledger
                WHERE payment_order_id = $1 AND account <> 'buyer' AND NOT reversal""", oid)
            if r and await self._ledger(c, oid, r["account"], r["credit"], True):
                await self._wallet(c, r["account"], -r["credit"])

    async def snapshot(self) -> dict:
        async with self.pool.acquire() as c, c.transaction(isolation="repeatable_read", readonly=True):
            w = await c.fetch(f"SELECT seller, balance FROM {self.s}.wallet")
            rows = await c.fetch(f"SELECT * FROM {self.s}.ledger ORDER BY id")
        return {"wallet": {r["seller"]: r["balance"] for r in w},
                "entries": [{"order": r["payment_order_id"], "account": r["account"], "debit": r["debit"],
                             "credit": r["credit"], "reversal": r["reversal"]} for r in rows]}

    async def tamper(self, seller, amount):
        await self.pool.execute(f"""INSERT INTO {self.s}.wallet VALUES ($1, $2)
            ON CONFLICT (seller) DO UPDATE SET balance = {self.s}.wallet.balance + EXCLUDED.balance""", seller, amount)
        return True, f"UPDATE {self.s}.wallet SET balance = balance + {amount:,} 이 그대로 통과했습니다. 원장에는 흔적이 없습니다."

    async def fix_wallet(self, seller, value):
        await self.pool.execute(f"UPDATE {self.s}.wallet SET balance = $2 WHERE seller = $1", seller, value)


class Split(Pg):
    """교재 순서: 지갑을 커밋하고(6·7단계) 이어서 원장을 커밋한다(8·9단계)."""

    async def record(self, o, fault, log, flag):
        await check_up()
        oid, seller, amount = o["payment_order_id"], o["seller_account"], int(o["amount"])
        if not o["wallet_updated"]:
            async with self.pool.acquire() as c:
                await self._wallet(c, seller, amount)
            if fault == "ledger_lost":
                raise Crash("지갑 잔액은 올랐는데 응답이 사라짐. wallet_updated 를 적지 못했다")
            await flag("wallet_updated")
            await log("지갑", "ok", f"잔액 +{amount:,} 커밋")
        else:
            await log("지갑", "info", "wallet_updated = TRUE 라서 건너뜀")
        if fault == "mid_crash":
            raise Crash("지갑만 커밋하고 원장을 쓰기 전에 죽음")
        async with self.pool.acquire() as c:
            new = await self._ledger(c, oid, seller, amount)
        await log("원장", "ok", "차변·대변 두 줄 커밋" if new else "이미 있는 기록이라 무시")
        return {}


class OneTx(Pg):
    """지갑과 원장을 트랜잭션 하나로 묶는다. 원장의 고유 키가 멱등 키 역할을 한다."""

    async def record(self, o, fault, log, flag):
        await check_up()
        oid, seller, amount = o["payment_order_id"], o["seller_account"], int(o["amount"])
        async with self.pool.acquire() as c, c.transaction():
            new = await self._ledger(c, oid, seller, amount)
            if new:
                if fault == "mid_crash":
                    raise Crash("원장만 쓰고 커밋 전에 죽음. 트랜잭션 전체가 취소됨")
                await self._wallet(c, seller, amount)
        if fault == "ledger_lost":
            raise Crash("커밋은 됐는데 응답이 사라짐")
        await log("원장", "ok", "지갑 + 원장을 한 번에 커밋" if new else "이미 있는 기록이라 지갑도 그대로 둠")
        return {}


# ── 블록체인 ──────────────────────────────────────────────────────────────
def b32(s: str) -> bytes:
    b = s.encode()
    assert len(b) <= 32
    return b.ljust(32, b"\0")


def unb32(b: bytes) -> str:
    return bytes(b).rstrip(b"\0").decode()


class Chain:
    GAS = 300_000

    def __init__(self):
        self.w3 = AsyncWeb3(AsyncHTTPProvider(RPC, request_kwargs={"timeout": 5}))
        self.art = json.load(open("PaymentLedger.json"))
        self.names = {v: k.split("(")[0] for k, v in self.art["methodIdentifiers"].items()}
        self.names[self.w3.keccak(text="setBalance(bytes32,uint256)")[:4].hex()] = "setBalance"   # 컨트랙트에 없는 함수
        self.lock = asyncio.Lock()          # 운영자 계정 하나의 nonce 가 꼬이지 않게 보내기만 한 줄로
        self.c = None
        self.interval = 0.0                 # 0 이면 트랜잭션마다 즉시 블록 생성
        self.blocks: dict[int, dict] = {}
        self.last_mined = 0.0

    async def rpc(self, method, *params):
        r = await self.w3.provider.make_request(method, list(params))
        if "error" in r:
            raise RuntimeError(r["error"]["message"])
        return r["result"]

    async def attach(self, saved: str | None) -> str:
        """저장된 주소에 컨트랙트가 있으면 이어 쓰고, 없으면 새로 배포한다."""
        self.op = (await self.w3.eth.accounts)[0]   # Anvil 이 잠금을 풀어 둔 테스트 계정
        await self.rpc("evm_setAutomine", True)
        if not saved or not await self.w3.eth.get_code(saved):
            f = self.w3.eth.contract(abi=self.art["abi"], bytecode=self.art["bytecode"]["object"])
            r = await self.w3.eth.wait_for_transaction_receipt(await f.constructor().transact({"from": self.op}))
            saved = r["contractAddress"]
        self.c = self.w3.eth.contract(address=saved, abi=self.art["abi"])
        await self.set_interval(self.interval)
        return saved

    async def set_interval(self, sec: float):
        self.interval = sec
        await self.rpc("evm_setAutomine", sec == 0)
        if sec == 0:
            await self.rpc("evm_mine")      # 기다리던 트랜잭션을 바로 담는다
        self.last_mined = time.time()

    async def mine_if_due(self):
        if self.interval and time.time() - self.last_mined >= self.interval:
            self.last_mined = time.time()
            await self.rpc("evm_mine")

    def _err(self, e: ContractCustomError) -> str:
        sel = str(e.data)[2:10] if e.data else ""
        for a in self.art["abi"]:
            if a["type"] == "error":
                sig = f"{a['name']}({','.join(i['type'] for i in a['inputs'])})"
                if self.w3.keccak(text=sig).hex().removeprefix("0x")[:8] == sel:
                    return a["name"]
        return "revert"

    async def _receipt(self, h):
        # 체인이 멈춰도 끝없이 기다리지 않는다
        return await self.w3.eth.wait_for_transaction_receipt(h, timeout=max(10, self.interval * 3), poll_latency=0.1)

    async def _find(self, oid) -> dict:
        ev = await self.c.events.Entry.get_logs(from_block=0, argument_filters={"orderId": b32(oid), "account": b32("buyer")})
        return {"tx_hash": self.w3.to_hex(ev[0]["transactionHash"]), "block_no": ev[0]["blockNumber"]} if ev else {}

    async def record(self, o, fault, log, flag):
        await check_up()
        oid = o["payment_order_id"]
        fn = self.c.functions.record(b32(oid), b32(o["seller_account"]), int(o["amount"]))
        try:
            gas = await fn.estimate_gas({"from": self.op})      # 미리 실행해 보기
        except ContractCustomError as e:
            if self._err(e) != "AlreadyRecorded":
                raise
            await log("컨트랙트", "info", "AlreadyRecorded: 이미 적힌 주문이라 거절. 성공으로 처리")
            return await self._find(oid)
        # 가스를 모자라게 주면 지갑을 올린 뒤 이벤트를 남기다가 멈춘다
        limit = gas - 1000 if fault == "mid_crash" else self.GAS
        async with self.lock:
            h = self.w3.to_hex(await fn.transact({"from": self.op, "gas": limit}))
        if fault == "ledger_lost":
            raise Crash("트랜잭션은 보냈는데 응답이 사라짐. 해시도 모른다")
        await flag("tx_hash", h)
        await log("체인", "info", f"트랜잭션 전송 {h[:10]}… 블록에 담기길 기다림")
        try:
            r = await self._receipt(h)
        except TimeExhausted:
            raise Crash("블록에 담겼는지 제시간에 확인하지 못함")
        if r["status"] == 0:
            found = await self._find(oid)
            if found:                       # 앞서 보낸 트랜잭션이 먼저 담긴 경우
                await log("컨트랙트", "info", "앞서 보낸 트랜잭션이 이미 적어 두어 이번 것은 취소됨")
                return found
            raise Crash(f"블록 #{r['blockNumber']} 에서 가스 부족으로 중단. 지갑·원장 변경이 모두 취소됨")
        await log("체인", "ok", f"블록 #{r['blockNumber']} 에 지갑 + 원장 기록 (가스 {r['gasUsed']:,})")
        return {"tx_hash": h, "block_no": r["blockNumber"]}

    async def reverse(self, oid):
        try:
            async with self.lock:
                h = await self.c.functions.reverse(b32(oid)).transact({"from": self.op})
        except ContractCustomError as e:
            if self._err(e) == "NotRecorded":
                return
            raise
        if (await self._receipt(h))["status"] == 0:
            raise Crash("역분개 트랜잭션이 취소됨")

    async def snapshot(self) -> dict:
        n = await self.w3.eth.block_number
        ev = await self.c.events.Entry.get_logs(from_block=0, to_block=n)
        entries = [{"order": unb32(e["args"]["orderId"]), "account": unb32(e["args"]["account"]),
                    "debit": e["args"]["debit"], "credit": e["args"]["credit"], "reversal": e["args"]["reversal"],
                    "block": e["blockNumber"]} for e in ev]
        sellers = sorted({e["account"] for e in entries} - {"buyer"})
        bal = await asyncio.gather(*(self.c.functions.wallet(b32(s)).call(block_identifier=n) for s in sellers))
        return {"wallet": dict(zip(sellers, bal)), "entries": entries}

    async def tamper(self, seller, amount):
        data = self.w3.keccak(text="setBalance(bytes32,uint256)")[:4] + b32(seller) + amount.to_bytes(32, "big")
        async with self.lock:
            h = await self.w3.eth.send_transaction({"from": self.op, "to": self.c.address, "data": data, "gas": 100_000})
        r = await self._receipt(h)
        return r["status"] == 1, (f"블록 #{r['blockNumber']} 에서 취소(revert)됐습니다. 컨트랙트에 잔액만 고치는 함수가 "
                                  "없어 운영자 계정으로도 안 됩니다. 시도한 기록은 블록에 남습니다.")

    async def fix_wallet(self, seller, value):
        raise RuntimeError("체인의 잔액은 직접 고칠 수 없음")

    async def recent_blocks(self, count=8) -> dict:
        n = await self.w3.eth.block_number
        for i in range(max(0, n - count + 1), n + 1):
            if i in self.blocks:
                continue
            b = await self.w3.eth.get_block(i, full_transactions=True)
            txs = []
            for t in b["transactions"]:
                try:
                    r = await self.w3.eth.get_transaction_receipt(t["hash"])
                except TransactionNotFound:
                    continue
                inp = self.w3.to_hex(t["input"])
                name = "배포" if t.get("to") is None else self.names.get(inp[2:10], "알 수 없는 함수")
                oid = unb32(bytes.fromhex(inp[10:74])) if name in ("record", "reverse") else ""
                txs.append({"hash": self.w3.to_hex(t["hash"]), "fn": name, "order": oid, "ok": r["status"] == 1, "gas": r["gasUsed"]})
            self.blocks[i] = {"n": i, "hash": self.w3.to_hex(b["hash"]), "parent": self.w3.to_hex(b["parentHash"]),
                              "at": b["timestamp"], "txs": txs}
        for k in [k for k in self.blocks if k < n - 40]:
            del self.blocks[k]
        pending = int((await self.rpc("txpool_status"))["pending"], 16)
        return {"height": n, "pending": pending, "address": self.c.address,
                "blocks": [self.blocks[i] for i in range(max(0, n - count + 1), n + 1)]}
