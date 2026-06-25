"""
Flink Debug — Checks if events land on source topic AND if Flink outputs anything.
"""

import json
import time
import sys
import struct
import threading
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from config.settings import get_kafka_config, TOPICS
from confluent_kafka import Producer, Consumer, KafkaError

CUSTOMER_ID = "cust_042"


def decode_message(raw_bytes):
    if raw_bytes is None:
        return None
    try:
        return json.loads(raw_bytes.decode("utf-8"))
    except:
        pass
    if len(raw_bytes) > 5 and raw_bytes[0] == 0x00:
        try:
            return json.loads(raw_bytes[5:].decode("utf-8"))
        except:
            pass
    for skip in range(1, 10):
        try:
            return json.loads(raw_bytes[skip:].decode("utf-8"))
        except:
            continue
    return {"_raw_hex": raw_bytes[:50].hex(), "_len": len(raw_bytes)}


def check_source_topic():
    """Verify our event actually lands on support.tickets."""
    print("\n--- CHECK 1: Does the event arrive on support.tickets? ---")
    config = get_kafka_config()
    config["group.id"] = f"debug-source-{int(time.time())}"
    config["auto.offset.reset"] = "latest"
    consumer = Consumer(config)
    consumer.subscribe([TOPICS["support"]])
    consumer.poll(2.0)  # join group

    # Produce
    producer = Producer(get_kafka_config())
    event = {
        "customer_id": CUSTOMER_ID,
        "name": "Sarah Chen",
        "email": "test@test.com",
        "company": "TechCorp",
        "plan": "Enterprise",
        "mrr": 1033,
        "event_type": "support_ticket",
        "subject": "Debug test",
        "severity": "high",
        "ticket_id": f"TKT-DBG-{int(time.time())}",
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S"),
    }
    producer.produce(TOPICS["support"], key=CUSTOMER_ID, value=json.dumps(event))
    producer.flush()
    print(f"   Produced to {TOPICS['support']}")

    # Check if we can read it back
    deadline = time.time() + 10
    found = False
    while time.time() < deadline:
        msg = consumer.poll(0.5)
        if msg and not msg.error():
            value = decode_message(msg.value())
            if value and value.get("customer_id") == CUSTOMER_ID:
                print(f"   ✅ Event confirmed on {TOPICS['support']} (offset: {msg.offset()})")
                found = True
                break
    if not found:
        print(f"   ❌ Event NOT found on {TOPICS['support']} — Kafka produce issue")
    consumer.close()
    return found


def check_risk_topic():
    """Check if ANYTHING is on customer.risk.scores (recent messages)."""
    print("\n--- CHECK 2: Any recent messages on customer.risk.scores? ---")
    config = get_kafka_config()
    config["group.id"] = f"debug-risk-{int(time.time())}"
    config["auto.offset.reset"] = "latest"
    consumer = Consumer(config)
    consumer.subscribe([TOPICS["risk_scores"]])

    deadline = time.time() + 15
    count = 0
    while time.time() < deadline:
        msg = consumer.poll(0.5)
        if msg and not msg.error():
            count += 1
            value = decode_message(msg.value())
            print(f"   Message #{count}: {json.dumps(value, indent=2) if isinstance(value, dict) else value}")
            if count >= 3:
                break

    if count == 0:
        print("   ❌ No messages on customer.risk.scores in 15 seconds")
        print("   → Flink is NOT writing output. Check statement status in Confluent Cloud.")
    else:
        print(f"   ✅ Found {count} messages — Flink IS producing output")
    consumer.close()
    return count > 0


def check_flink_output_with_produce():
    """Produce and wait 60s for Flink to process."""
    print("\n--- CHECK 3: Produce + wait 60s for Flink output ---")
    config = get_kafka_config()
    config["group.id"] = f"debug-wait-{int(time.time())}"
    config["auto.offset.reset"] = "latest"
    consumer = Consumer(config)
    consumer.subscribe([TOPICS["risk_scores"]])
    consumer.poll(2.0)

    # Produce
    producer = Producer(get_kafka_config())
    event = {
        "customer_id": CUSTOMER_ID,
        "name": "Sarah Chen",
        "email": "test@test.com",
        "company": "TechCorp",
        "plan": "Enterprise",
        "mrr": 1033,
        "event_type": "support_ticket",
        "subject": "Speed test 60s",
        "severity": "high",
        "ticket_id": f"TKT-60S-{int(time.time())}",
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S"),
    }
    t0 = time.time()
    producer.produce(TOPICS["support"], key=CUSTOMER_ID, value=json.dumps(event))
    producer.flush()
    print(f"   Produced at {time.strftime('%H:%M:%S')} — waiting up to 60s...")

    deadline = time.time() + 60
    while time.time() < deadline:
        msg = consumer.poll(0.5)
        if msg and not msg.error():
            value = decode_message(msg.value())
            latency = (time.time() - t0) * 1000
            print(f"\n   ⚡ GOT FLINK OUTPUT in {latency:.0f}ms ({latency/1000:.1f}s)")
            print(f"   Value: {json.dumps(value, indent=2) if isinstance(value, dict) else value}")
            consumer.close()
            return
        # Progress indicator
        elapsed = int(time.time() - t0)
        if elapsed % 10 == 0 and elapsed > 0:
            print(f"   ... {elapsed}s elapsed, still waiting...")

    print("   ❌ Nothing after 60 seconds. Flink statement is likely not running or misconfigured.")
    consumer.close()


if __name__ == "__main__":
    print("=" * 50)
    print("FLINK DIAGNOSTIC")
    print("=" * 50)

    source_ok = check_source_topic()
    if not source_ok:
        print("\n⛔ Fix: Events aren't reaching Kafka. Check credentials/topic name.")
        sys.exit(1)

    risk_ok = check_risk_topic()

    if not risk_ok:
        print("\n⚠️  Flink not producing. Running extended 60s wait test...")
        check_flink_output_with_produce()
    else:
        print("\n✅ Flink is active! Your 30s test probably just missed the window timing.")
        print("   Run 'python test_flink_speed.py' again — it should work now.")
