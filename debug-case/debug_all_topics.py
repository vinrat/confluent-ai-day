#!/usr/bin/env python3
"""
Comprehensive Kafka debug - check all topics for messages
"""

import os
import json
from confluent_kafka import Consumer, TopicPartition
from datetime import datetime

def check_all_topics():
    """Check all RevenueOS topics for messages"""
    
    config = {
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "pkc-921jm.us-east-2.aws.confluent.cloud:9092"),
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": os.getenv("KAFKA_SASL_USERNAME", "FYY3TFKSNBUAWOFD"),
        "sasl.password": os.getenv("KAFKA_SASL_PASSWORD", "cflt5p6vtClaxcWW9+cAFHQZFUL8IGcfjaIlnBUbbFV+1qQ94qHyrM2BW+khf2EQ"),
        "group.id": "debug-all-topics",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": "false"
    }
    
    consumer = Consumer(config)
    
    # All RevenueOS topics
    topics_to_check = [
        "orders.events",
        "payments.events", 
        "support.tickets.clean",
        "email.engagement",
        "customer.risk.scores",
        "agent.actions",
        "support.tickets.summary"
    ]
    
    print("🔍 Comprehensive Kafka Topic Analysis")
    print("=" * 60)
    
    for topic in topics_to_check:
        print(f"\n📋 Topic: {topic}")
        try:
            # Check watermarks for partition 0
            tp = TopicPartition(topic, 0)
            low, high = consumer.get_watermark_offsets(tp, timeout=10)
            
            message_count = high - low
            print(f"   Messages: {message_count} (low: {low}, high: {high})")
            
            if message_count > 0:
                print(f"   ✅ HAS MESSAGES - checking latest...")
                
                # Subscribe and get latest messages
                consumer.subscribe([topic])
                
                # Seek to recent messages (last 5 or all if fewer)
                consumer.assign([TopicPartition(topic, 0, max(0, high - 5))])
                
                messages_read = 0
                for _ in range(10):  # Try to read up to 10 messages
                    msg = consumer.poll(1.0)
                    if msg is None:
                        break
                    if msg.error():
                        continue
                        
                    try:
                        value = json.loads(msg.value().decode('utf-8'))
                        messages_read += 1
                        
                        # Show message info
                        event_type = value.get('event_type', 'unknown')
                        customer_id = value.get('customer_id', 'unknown')
                        timestamp = value.get('timestamp', 'no timestamp')
                        
                        print(f"     Message {messages_read}: {event_type} for {customer_id} at {timestamp}")
                        
                        # For support tickets, show subject
                        if 'subject' in value:
                            print(f"       Subject: {value['subject'][:50]}...")
                            
                    except Exception as e:
                        print(f"     ⚠️  Failed to parse message: {e}")
                        
                print(f"   📖 Read {messages_read} recent messages")
                
            else:
                print(f"   ❌ NO MESSAGES")
                
        except Exception as e:
            print(f"   ❌ Error accessing topic: {e}")
    
    consumer.close()
    
    print(f"\n" + "=" * 60)
    print(f"🎯 Summary:")
    print(f"   If support.tickets.clean has messages → Flink should process them")
    print(f"   If support.tickets.summary has messages → Flink is working!")
    print(f"   If both empty → Need to file tickets through customer portal")

if __name__ == "__main__":
    check_all_topics()