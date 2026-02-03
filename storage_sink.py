from confluent_kafka import Consumer
import json
import os
from datetime import datetime, timezone

BOOTSTRAP = "localhost:9092"
GROUP_ID = "storage-sink"
TOPICS = ["auth-events", "order-events", "payment-events"]

conf = {
    "bootstrap.servers": BOOTSTRAP,
    "group.id": GROUP_ID,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,     # manual commit
}

def s3_path(topic: str, dt: datetime) -> str:
    # Simulate S3 partitioning: s3_sim/<topic>/dt=YYYY-MM-DD/events.jsonl
    day = dt.strftime("%Y-%m-%d")
    folder = os.path.join("s3_sim", topic, f"dt={day}")
    os.makedirs(folder, exist_ok=True)
    return os.path.join(folder, "events.jsonl")

def main():
    c = Consumer(conf)
    c.subscribe(TOPICS)

    try:
        while True:
            msg = c.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print("Consumer error:", msg.error())
                continue

            topic = msg.topic()
            key = msg.key().decode() if msg.key() else None
            value = msg.value().decode()

            # Write to "S3" (local file)
            now = datetime.now(timezone.utc)
            path = s3_path(topic, now)

            record = {
                "kafka_topic": topic,
                "kafka_partition": msg.partition(),
                "kafka_offset": msg.offset(),
                "key": key,
                "value": json.loads(value),
                "ingested_at": now.isoformat(),
            }

            with open(path, "a", encoding="utf-8") as f:
                f.write(json.dumps(record, ensure_ascii=False) + "\n")
            
            # Commit AFTER successful write (at-least-once)
            c.commit(message=msg)
            print(f"✅ wrote {topic} offset={msg.offset()} -> {path}")

    except KeyboardInterrupt:
        print("Stopping...")
    finally:
        c.close()

if __name__ == "__main__":
    main()
