from confluent_kafka import Consumer
import json
import time
from collections import deque, defaultdict

BOOTSTRAP = "localhost:9092"
GROUP_ID = "monitoring-alert"
TOPICS = ["auth-events", "payment-events"]

conf = {
    "bootstrap.servers": BOOTSTRAP,
    "group.id": GROUP_ID,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
}

WINDOW_SECOND = 60

THRESHOLDS = {
    "login_failed": 5,
    "payment_failed": 3,
}

events = defaultdict(deque)

def prune(now: float, event_type: str) -> None:
    dq = events[event_type]
    while dq and now - dq[0] > WINDOW_SECOND:
        dq.popleft()

def count_in_window(now: float, event_type: str) -> int:
    prune(now, event_type)
    return len(events[event_type])

def main():
    c = Consumer(conf)
    c.subscribe(TOPICS)
    print("Starting monitoring...")

    try:
        while True:
            msg = c.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print("Consumer error:", msg.error())
                continue
        
            payload = json.loads(msg.value().decode("utf-8"))
            event_type = payload.get("event_type")
            now = time.time()

            if event_type in THRESHOLDS:
                events[event_type].append(now)
                count = count_in_window(now, event_type)

                if count >= THRESHOLDS[event_type]:
                    print(f"🚨 ALERT: High number of '{event_type}' events: {count} in the last {WINDOW_SECOND} seconds.")
    except KeyboardInterrupt:
        print("Stopping monitoring...")
    finally:
        c.close()

if __name__ == "__main__":
    main()