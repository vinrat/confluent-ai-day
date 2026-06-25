#!/usr/bin/env python3
"""
Check ALL messages in support.tickets.clean topic from the beginning
"""
import json
import time
from confluent_kafka import Consumer, KafkaError
from config.settings import get_kafka_config, TOPICS

def check_all_messages(topic_name, max_messages=50):
    """Check ALL messages in topic from beginning"""
    print(f"\n🔍 Checking ALL messages in: {topic_name}")
    print("=" * 60)
    
    try:
        config = get_kafka_config()
        config["group.id"] = f"debug-all-{int(time.time())}"
        config["auto.offset.reset"] = "earliest"  # Read from beginning
        config["enable.auto.commit"] = False
        
        consumer = Consumer(config)
        consumer.subscribe([topic_name])
        
        messages = []
        timeout_count = 0
        
        print("📖 Reading from beginning of topic...")
        
        while len(messages) < max_messages and timeout_count < 20:
            msg = consumer.poll(1.0)
            
            if msg is None:
                timeout_count += 1
                if timeout_count % 5 == 0:
                    print(f"⏳ Still reading... found {len(messages)} messages")
                continue
                
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    print(f"✅ Reached end of partition {msg.partition()}")
                    timeout_count += 1
                else:
                    print(f"❌ Error: {msg.error()}")
                continue
            
            try:
                # Handle both raw JSON and schema registry format
                raw_value = msg.value()
                if raw_value:
                    # Try schema registry format first
                    if len(raw_value) > 5 and raw_value[0] == 0x00:
                        value = json.loads(raw_value[5:].decode('utf-8'))
                    else:
                        value = json.loads(raw_value.decode('utf-8'))
                    
                    messages.append({
                        "offset": msg.offset(),
                        "partition": msg.partition(),
                        "key": msg.key().decode('utf-8') if msg.key() else None,
                        "customer_id": value.get("customer_id"),
                        "event_type": value.get("event_type"),
                        "severity": value.get("severity"),
                        "subject": value.get("subject"),
                        "timestamp": value.get("timestamp"),
                    })
                    
            except Exception as e:
                print(f"❌ Failed to decode message at offset {msg.offset()}: {e}")
        
        consumer.close()
        
        if messages:
            print(f"\n✅ Found {len(messages)} total messages in {topic_name}:")
            print("=" * 60)
            for i, msg in enumerate(messages):
                print(f"📨 {i+1}. Offset {msg['offset']} | Key: {msg['key']} | Customer: {msg['customer_id']}")
                print(f"    Event: {msg['event_type']} | Severity: {msg['severity']}")
                print(f"    Subject: {msg['subject']}")
                print(f"    Time: {msg['timestamp']}")
                print()
        else:
            print("❌ No messages found in topic")
            
        return len(messages)
            
    except Exception as e:
        print(f"❌ Error checking topic: {e}")
        import traceback
        traceback.print_exc()
        return 0

if __name__ == "__main__":
    print("🔍 COMPLETE TOPIC SCAN")
    print("=" * 60)
    
    # Check your clean topic
    message_count = check_all_messages("support.tickets.clean", 50)
    
    if message_count > 0:
        print(f"\n✅ SUCCESS: Found {message_count} messages in support.tickets.clean")
        print("🎯 Now checking if Flink is processing them...")
        
        # Check if Flink produced any output
        print("\n" + "="*60)
        flink_output_count = check_all_messages("customer.risk.scores", 20)
        
        if flink_output_count > 0:
            print(f"\n🎉 FLINK IS WORKING! Found {flink_output_count} risk score outputs")
        else:
            print(f"\n⚠️  Flink input has {message_count} messages but no output")
            print("   → Check Flink SQL query status in Confluent Cloud")
            print("   → Make sure query references 'support.tickets.clean'")
    else:
        print("\n❌ No messages in support.tickets.clean")
        print("   → Try running: python fire_test_events.py")