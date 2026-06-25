"""
Flink Latency Test — Measures end-to-end time from produce to Flink output.

Usage:
    python test_flink_speed.py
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
result = {"received": False, "latency_ms": 0}


def decode_message(raw_bytes):
    """Decode message that may be Schema Registry encoded or plain JSON."""
    if raw_bytes is None:
        return None

    # Try plain JSON first
    try:
        return json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        pass

    # Schema Registry format: magic byte (0x00) + 4-byte schema ID + payload
    if len(raw_bytes) > 5 and raw_bytes[0] == 0x00:
        schema_id = struct.unpack(">I", raw_bytes[1:5])[0]
        payload = raw_bytes[5:]
        try:
            return json.loads(payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            # Might be Avro — try to extract readable fields
            print(f"   Schema ID: {schema_id}, payload length: {len(payload)} bytes")
            # Try latin-1 as fallback to see raw content
            try:
                text = payload.decode("latin-1")
                print(f"   Raw payload (latin-1): {text[:200]}")
            except:
                pass
            return None

    # Confluent Flink may use a different wire format
    # Try skipping first N bytes and look for JSON
    for skip in [1, 2, 4, 5, 6, 7, 8]:
        try:
            return json.loads(raw_bytes[skip:].decode("utf-8"))
        except:
            continue

    # Last resort: print hex dump
    print(f"   Cannot decode. First 30 bytes: {raw_bytes[:30].hex()}")
    print(f"   Total length: {len(raw_bytes)} bytes")
    return None


def consumer_thread():
    """Listen for Flink output on customer.risk.scores."""
    config = get_kafka_config()
    config["group.id"] = f"flink-speed-test-{int(time.time())}"
    config["auto.offset.reset"] = "latest"
    config["enable.auto.commit"] = "true"

    consumer = Consumer(config)
    consumer.subscribe([TOPICS["risk_scores"]])

    # Pre-poll to join group
    consumer.poll(2.0)
    print("✅ Consumer ready on customer.risk.scores")

    # Signal main thread to produce
    ready_event.set()

    deadline = time.time() + 30
    msg_count = 0
    while time.time() < deadline:
        msg = consumer.poll(0.1)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                print(f"   Consumer error: {msg.error()}")
            continue

        msg_count += 1
        print(f"\n📥 Message #{msg_count} received (offset: {msg.offset()}, partition: {msg.partition()})")

        # Decode value
        value = decode_message(msg.value())

        # Also decode key
        key = None
        if msg.key():
            try:
                key = msg.key().decode("utf-8")
            except:
                key = decode_message(msg.key())

        print(f"   Key: {key}")
        print(f"   Value: {json.dumps(value, indent=2) if value else 'DECODE FAILED'}")

        if value and value.get("customer_id") == CUSTOMER_ID:
            result["received"] = True
            result["latency_ms"] = (time.time() - produce_time) * 1000
            result["risk_level"] = value.get("risk_level", "?")
            result["data"] = value
            break
        elif value:
            print(f"   (Not our customer: {value.get('customer_id', '?')})")

    if msg_count == 0:
        print("   No messages received at all")
    elif not result["received"]:
        print(f"   Received {msg_count} messages but none matched customer_id={CUSTOMER_ID}")

    consumer.close()


ready_event = threading.Event()
produce_time = 0

# Start consumer first
print("🔄 Starting consumer on customer.risk.scores...")
t = threading.Thread(target=consumer_thread, daemon=True)
t.start()

# Wait for consumer to be ready
ready_event.wait(timeout=10)
time.sleep(1)

# Produce test event
print(f"\n📤 Producing test event to {TOPICS['support']}...")
config = get_kafka_config()
producer = Producer(config)

event = {
    "customer_id": CUSTOMER_ID,
    "name": "Sarah Chen",
    "email": "test@test.com",
    "company": "TechCorp",
    "plan": "Enterprise",
    "mrr": 1033,
    "event_type": "support_ticket",
    "subject": "Flink speed test",
    "severity": "high",
    "ticket_id": f"TKT-SPEED-{int(time.time())}",
    "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S"),
}

produce_time = time.time()
producer.produce(TOPICS["support"], key=CUSTOMER_ID, value=json.dumps(event))
producer.flush()
print(f"✅ Produced at {time.strftime('%H:%M:%S')}")
print("⏳ Waiting for Flink output...\n")

# Wait for result
t.join(timeout=35)

print(f"\n{'='*50}")
if result["received"]:
    latency = result["latency_ms"]
    print(f"⚡ FLINK LATENCY: {latency:.0f}ms ({latency/1000:.1f}s)")
    print(f"   Risk Level: {result['risk_level']}")
    if latency < 5000:
        print("   🟢 FAST — under 5 seconds")
    elif latency < 10000:
        print("   🟡 OK — under 10 seconds")
    else:
        print("   🔴 SLOW — reduce window interval")
else:
    print("❌ TIMEOUT — No matching Flink output in 30 seconds")
print(f"{'='*50}")
