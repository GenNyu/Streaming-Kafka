from confluent_kafka import Producer
import json
import uuid
from datetime import datetime, timezone

BOOTSTRAP = "localhost:9092"

p = Producer({"bootstrap.servers": BOOTSTRAP})

def delivery_report(err, msg):
    if err is not None:
        print("❌ Delivery failed:", err)
    else:
        k = msg.key().decode() if msg.key() else None
        print(f"✅ {msg.topic()} [partition={msg.partition()} offset={msg.offset()}] key={k}")

def send(topic: str, key: str, value: dict):
    p.produce(
        topic=topic,
        key=key.encode(),
        value=json.dumps(value).encode(),
        callback=delivery_report,
    )

ts = datetime.now(timezone.utc).isoformat()

auth_event = {
    "schema_version": 1,
    "event_type": "login_success",
    "user_id": "USER-002",
    "ts": ts,
}

payment_event = {
    "schema_version": 1,
    "event_type": "payment_success",
    "order_id": "ORDER-0006",
    "payment_id": f"PAY-{uuid.uuid4().hex[:8]}",
    "payment_method": "CREDIT_CARD",
    "amount": 49.99,
    "ts": ts,
}

send("auth-events", auth_event["user_id"], auth_event)
send("payment-events", payment_event["order_id"], payment_event)

p.flush(10)
print("Done.")
