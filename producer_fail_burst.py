from confluent_kafka import Producer
import json
from datetime import datetime, timezone

p = Producer({"bootstrap.servers": "localhost:9092"})

def send(topic: str, key: str, value: dict) -> None:
    p.produce(
        topic=topic,
        key=key.encode(),
        value=json.dumps(value).encode(),
    )

for i in range(7):
    ts = datetime.now(timezone.utc).isoformat()
    auth_event = {
        "schema_version": 1,
        "event_type": "login_failed",
        "user_id": "USER-001",
        "failure_reason": "INVALID_CREDENTIALS",
        "ts": ts,
    }
    send("auth-events", auth_event["user_id"], auth_event)

for i in range(4):
    ts = datetime.now(timezone.utc).isoformat()
    payment_event = {
        "schema_version": 1,
        "event_type": "payment_failed",
        "order_id": f"ORDER-5678",
        "payment_id": f"PAY-FAIL-{i+1}",
        "payment_method": "CREDIT_CARD",
        "amount": 49.99,
        "ts": ts,
    }
    send("payment-events", payment_event["payment_id"], payment_event)

p.flush(10)
print("sent bursts")