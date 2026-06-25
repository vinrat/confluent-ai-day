#!/usr/bin/env python3
"""
Quick debug script to check Kafka topic contents
"""
import json
from confluent_kafka import Consumer, KafkaError
from config.settings import get_kafka_config, TOPICS

def check_topic(topic_name, max_messages=10):
    """Check recent messages in a topic"""
    print(f"\n🔍 Checking topic: {topic_name}")
    print("=" * 50)
    
    try:
        config = get_kafka_config()
        config["group.id"] = f"debug-consumer-{int(time.time())}"
        config["auto.offset.reset"] = "latest"  # Check recent messages
        config["enable.auto.commit"] = False
        
        consumer = Consumer(config)
        consumer.subscribe([topic_name])
        
        messages = []
        timeout_count = 0
        
        while len(messages) < max_messages and timeout_count < 10:
            msg = consumer.poll(1.0)
            
            if msg is None:
                timeout_count += 1
                continue
                
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"❌ Error: {msg.error()}")
                continue
            
            try:
                # Handle schema registry format (first 5 bytes are schema info)
                raw_value = msg.value()
                if raw_value and len(raw_value) > 5 and raw_value[0] == 0x00:
                    # Skip schema registry bytes
                    value = json.loads(raw_value[5:].decode('utf-8'))
                else:
                    value = json.loads(raw_value.decode('utf-8'))
                
                messages.append({
                    "offset": msg.offset(),
                    "partition": msg.partition(), 
                    "key": msg.key().decode('utf-8') if msg.key() else None,
                    "value": value,
                    "timestamp": msg.timestamp()
                })
                
            except Exception as e:
                print(f"❌ Failed to decode message: {e}")
        
        consumer.close()
        
        if messages:
            print(f"✅ Found {len(messages)} recent messages:")
            for i, msg in enumerate(messages):
                print(f"\n📨 Message {i+1}:")
                print(f"   Offset: {msg['offset']}")
                print(f"   Key: {msg['key']}")
                print(f"   Value: {json.dumps(msg['value'], indent=2)[:200]}...")
        else:
            print("❌ No recent messages found")
            
    except Exception as e:
        print(f"❌ Error checking topic: {e}")

if __name__ == "__main__":
    import time
    
    print("🔍 KAFKA TOPIC DEBUG")
    print("=" * 60)
    
    # Check source topic (your events)
    check_topic("support.tickets.clean", 5)
    
    # Check Flink output topic  
    check_topic("customer.risk.scores", 5)
    
    print(f"\n💡 If support.tickets.clean has messages but customer.risk.scores is empty:")
    print("   → Flink query might not be processing correctly")
    print("   → Check Flink SQL Workspace for errors")
    
    print(f"\n💡 If both topics are empty:")
    print("   → Run: python fire_test_events.py")
    print("   → Then run this script again")