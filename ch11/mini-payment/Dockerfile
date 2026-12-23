# 1) 컨트랙트 컴파일 + 테스트 (실패하면 이미지가 안 만들어진다)
FROM ghcr.io/foundry-rs/foundry:v1.5.1 AS contracts
WORKDIR /work
COPY --chown=foundry contracts/ .
RUN forge test && forge build

# 2) 결제 서비스 · 가짜 PSP (같은 이미지에서 MODULE 만 바꿔 띄운다)
FROM python:3.12-slim
WORKDIR /app
COPY app/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app/ .
COPY --from=contracts /work/out/PaymentLedger.sol/PaymentLedger.json .
COPY contracts/src/PaymentLedger.sol static/
ENV PYTHONUNBUFFERED=1
CMD ["sh", "-c", "exec uvicorn ${MODULE}:app --host 0.0.0.0 --port 8000 --log-level warning"]
