#!/usr/bin/env python3
"""
Flink Processing Debug Script
Diagnoses why Flink SQL is failing and provides solutions
"""

import json
import time
from datetime import datetime, timezone
from confluent_kafka import Consumer, TopicPartition
import sys
import os
sys.path.append(os.path.dirname(os.path.dirname(__file__)))

from config.settings import get_kafka_config, TOPICS


def check_topic_messages(topic_name, max_messages=10):
    """Reads recent messages from a topic to analyze schema compliance."""
    print(f"\n🔍 Analyzing recent messages in {topic_name}")
    print("-" * 50)
    
    config = get_kafka_config()
    config["group.id"] = f"debug-schema-check-{int(time.time())}"
    config["auto.offset.reset"] = "earliest" 
    config["enable.auto.commit"] = False
    
    consumer = Consumer(config)
    
    try:
        # Subscribe to topic
        consumer.subscribe([topic_name])
        
        messages = []
        deadline = time.time() + 5  # 5 second timeout
        
        while time.time() < deadline and len(messages) < max_messages:
            msg = consumer.poll(0.5)
            if msg is None:
                continue
            if msg.error():
                print(f"❌ Consumer error: {msg.error()}")
                continue
                
            try:
                value = json.loads(msg.value().decode('utf-8'))
                messages.append({
                    "offset": msg.offset(),
                    "partition": msg.partition(), 
                    "key": msg.key().decode('utf-8') if msg.key() else None,
                    "value": value,
                    "timestamp": msg.timestamp()[1] if msg.timestamp()[0] != -1 else None
                })
            except json.JSONDecodeError as e:
                print(f"❌ JSON decode error at offset {msg.offset()}: {e}")
                print(f"   Raw value: {msg.value()}")
        
        if not messages:
            print("ℹ️  No messages found in topic (might be empty)")
            return []
            
        print(f"📊 Found {len(messages)} messages:")
        
        for i, msg in enumerate(messages[-5:], 1):  # Show last 5
            print(f"\n📬 Message {i}:")
            print(f"   Offset: {msg['offset']}")
            print(f"   Key: {msg['key']}")
            print(f"   Timestamp: {datetime.fromtimestamp(msg['timestamp']/1000) if msg['timestamp'] else 'None'}")
            
            # Check for schema compliance
            value = msg['value']
            issues = check_message_schema_compliance(topic_name, value)
            
            if issues:
                print(f"   ❌ Schema Issues:")
                for issue in issues:
                    print(f"      - {issue}")
            else:
                print(f"   ✅ Schema Compliant")
                
            print(f"   📋 Fields: {list(value.keys()) if isinstance(value, dict) else 'Not a JSON object'}")
        
        return messages
        
    finally:
        consumer.close()


def check_message_schema_compliance(topic_name, message):
    """Checks if a message complies with expected schema."""
    issues = []
    
    if not isinstance(message, dict):
        issues.append("Message is not a JSON object")
        return issues
    
    # Expected schemas per topic
    expected_schemas = {
        TOPICS["support"]: {
            "required": ["customer_id", "event_type", "ticket_id", "subject", "severity", "timestamp"],
            "event_types": ["support_ticket"]
        },
        TOPICS["payments"]: {
            "required": ["customer_id", "event_type", "amount", "timestamp"],
            "event_types": ["payment_failed", "payment_success"]
        },
        TOPICS["orders"]: {
            "required": ["customer_id", "event_type", "timestamp"],
            "event_types": ["order", "cart_abandoned"]
        },
        TOPICS["email"]: {
            "required": ["customer_id", "event_type", "timestamp"],
            "event_types": ["email_unsubscribe", "email_open", "email_click"]
        }
    }
    
    schema = expected_schemas.get(topic_name)
    if not schema:
        issues.append(f"No schema definition for topic {topic_name}")
        return issues
    
    # Check required fields
    for field in schema["required"]:
        if field not in message:
            issues.append(f"Missing required field: {field}")
    
    # Check event_type values
    if "event_type" in message:
        event_type = message["event_type"]
        if event_type not in schema["event_types"]:
            issues.append(f"Invalid event_type '{event_type}'. Expected one of: {schema['event_types']}")
    
    # Check timestamp format
    if "timestamp" in message:
        ts = message["timestamp"]
        if isinstance(ts, (int, float)):
            issues.append(f"Timestamp should be ISO string, not numeric: {ts}")
        elif isinstance(ts, str):
            try:
                datetime.fromisoformat(ts.replace('Z', '+00:00'))
            except ValueError:
                issues.append(f"Invalid timestamp format: {ts}")
    
    return issues


def diagnose_flink_processing():
    """Main diagnostic function."""
    print("🔧 RevenueOS Flink Processing Diagnostic")
    print("=" * 60)
    
    print("📋 Configuration:")
    print(f"   FLINK_ENABLED: {os.getenv('FLINK_ENABLED', 'false')}")
    print(f"   Topics configured: {len(TOPICS)}")
    
    # Check each source topic
    source_topics = [
        TOPICS["orders"],
        TOPICS["payments"], 
        TOPICS["support"],
        TOPICS["email"]
    ]
    
    all_issues = []
    
    for topic in source_topics:
        messages = check_topic_messages(topic, max_messages=10)
        if messages:
            print(f"\n✅ Topic {topic} has {len(messages)} messages")
        else:
            print(f"\n⚠️  Topic {topic} appears empty or unreachable")
    
    # Check output topic
    print(f"\n🎯 Checking Flink output topic: {TOPICS['risk_scores']}")
    risk_messages = check_topic_messages(TOPICS["risk_scores"], max_messages=5)
    
    if risk_messages:
        print(f"✅ Flink is producing output: {len(risk_messages)} risk score messages")
    else:
        print("❌ No output from Flink - this indicates processing issues")
        print("\n🔧 Possible Solutions:")
        print("1. Check Flink SQL job status in Confluent Cloud")
        print("2. Verify input topics have schema-compliant messages")
        print("3. Check Flink job logs for errors")
        print("4. Ensure unified_events view is properly defined")
    
    print("\n" + "=" * 60)
    print("🏁 Diagnostic Complete")
    
    if risk_messages:
        print("✅ System appears to be working - Flink is processing events")
    else:
        print("❌ Issues detected - see solutions above")


def send_one_perfect_test_event():
    """Sends one perfectly formatted test event to verify Flink processing."""
    print("\n🧪 Sending One Perfect Test Event...")
    
    from confluent_kafka import Producer
    
    config = get_kafka_config()
    producer = Producer(config)
    
    # Perfect test event for support.tickets
    now = datetime.now(timezone.utc).isoformat()
    perfect_event = {
        "customer_id": "flink_test_001",
        "name": "Flink Test Customer", 
        "email": "flinktest@example.com",
        "company": "Flink Test Corp",
        "plan": "Enterprise",
        "mrr": 1200,
        "event_type": "support_ticket",
        "ticket_id": "FLINK-TEST-001",
        "subject": "Testing Flink SQL processing", 
        "severity": "high",
        "timestamp": now
    }
    
    try:
        topic = TOPICS["support"]
        key = perfect_event["customer_id"]
        value = json.dumps(perfect_event)
        
        producer.produce(topic, key=key, value=value)
        producer.flush()
        
        print(f"✅ Sent perfect test event to {topic}")
        print(f"   Customer: {key}")
        print(f"   Event: {perfect_event['event_type']}")
        print(f"   Timestamp: {now}")
        print()
        print("⏳ Wait 10-30 seconds, then check customer.risk.scores topic")
        print("   If Flink is working, you should see a risk score event")
        
    except Exception as e:
        print(f"❌ Failed to send test event: {e}")


if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description="Debug Flink processing issues")
    parser.add_argument("--topic", help="Check specific topic only")
    parser.add_argument("--send-test", action="store_true", help="Send one perfect test event")
    parser.add_argument("--quick", action="store_true", help="Quick check of risk scores topic only")
    
    args = parser.parse_args()
    
    if args.send_test:
        send_one_perfect_test_event()
    elif args.quick:
        check_topic_messages(TOPICS["risk_scores"], max_messages=5)
    elif args.topic:
        check_topic_messages(args.topic, max_messages=10)
    else:
        diagnose_flink_processing()