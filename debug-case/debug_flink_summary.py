#!/usr/bin/env python3
"""
Debug script to check if Flink ticket summary is producing messages.
"""

import os
import json
from confluent_kafka import Consumer, TopicPartition
from datetime import datetime, timedelta

def check_flink_ticket_summary():
    """Check if Flink is producing to support.tickets.summary topic"""
    
    # Load config from environment  
    config = {
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "pkc-921jm.us-east-2.aws.confluent.cloud:9092"),
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN", 
        "sasl.username": os.getenv("KAFKA_SASL_USERNAME", "FYY3TFKSNBUAWOFD"),
        "sasl.password": os.getenv("KAFKA_SASL_PASSWORD", "cflt5p6vtClaxcWW9+cAFHQZFUL8IGcfjaIlnBUbbFV+1qQ94qHyrM2BW+khf2EQ"),
        "group.id": "debug-flink-checker",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": "false"
    }
    
    consumer = Consumer(config)
    topic = "support.tickets.summary"
    
    print(f"🔍 Checking Flink output topic: {topic}")
    
    try:
        # Get topic partition info
        tp = TopicPartition(topic, 0)
        low_offset, high_offset = consumer.get_watermark_offsets(tp, timeout=10)
        
        print(f"📊 Topic watermarks: low={low_offset}, high={high_offset}")
        print(f"📈 Total messages in topic: {high_offset - low_offset}")
        
        if high_offset == low_offset:
            print("❌ No messages found in topic - Flink may not be producing yet")
            print("💡 Solutions:")
            print("   1. File some support tickets through customer portal")
            print("   2. Wait 5+ minutes for Flink tumbling window") 
            print("   3. Check Flink SQL job is running in Confluent Cloud")
            return False
        
        # Subscribe and read recent messages
        consumer.subscribe([topic])
        print(f"👂 Listening for recent messages (timeout: 10s)...")
        
        messages_found = 0
        deadline = datetime.now().timestamp() + 10  # 10 second timeout
        
        while datetime.now().timestamp() < deadline and messages_found < 5:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"❌ Consumer error: {msg.error()}")
                continue
                
            # Parse message
            try:
                raw_value = msg.value()
                
                # Handle potential Schema Registry encoding
                if raw_value and len(raw_value) > 5 and raw_value[0] == 0x00:
                    # Skip Schema Registry magic bytes
                    value = json.loads(raw_value[5:].decode('utf-8'))
                else:
                    value = json.loads(raw_value.decode('utf-8'))
                
                messages_found += 1
                
                print(f"✅ Message {messages_found}:")
                print(f"   Ticket Count: {value.get('ticket_count', 0)}")
                print(f"   Window End: {value.get('window_end', 'N/A')}")
                print(f"   Subjects Preview: {str(value.get('subjects', ''))[:100]}...")
                print(f"   Partition: {msg.partition()}, Offset: {msg.offset()}")
                print()
                
            except Exception as e:
                print(f"⚠️  Failed to parse message: {e}")
                print(f"   Raw value: {raw_value[:100]}...")
                
        if messages_found > 0:
            print(f"🎉 Found {messages_found} Flink ticket summary messages!")
            print("✅ Flink is working and producing summaries")
            return True
        else:
            print("⏰ No recent messages found in 10s timeout")
            print("💡 Flink may be working but no summaries in last few minutes")
            
    except Exception as e:
        print(f"❌ Error checking topic: {e}")
        return False
    finally:
        consumer.close()
    
    return False

def check_source_tickets():
    """Check if there are tickets in the source topic that Flink should process"""
    
    config = {
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "pkc-921jm.us-east-2.aws.confluent.cloud:9092"),
        "security.protocol": "SASL_SSL", 
        "sasl.mechanisms": "PLAIN",
        "sasl.username": os.getenv("KAFKA_SASL_USERNAME", "FYY3TFKSNBUAWOFD"),
        "sasl.password": os.getenv("KAFKA_SASL_PASSWORD", "cflt5p6vtClaxcWW9+cAFHQZFUL8IGcfjaIlnBUbbFV+1qQ94qHyrM2BW+khf2EQ"),
        "group.id": "debug-source-checker",
        "auto.offset.reset": "latest", # Check recent messages
        "enable.auto.commit": "false"
    }
    
    consumer = Consumer(config)
    source_topic = "support.tickets.clean"
    
    print(f"🔍 Checking source topic: {source_topic}")
    
    try:
        tp = TopicPartition(source_topic, 0)
        low_offset, high_offset = consumer.get_watermark_offsets(tp, timeout=10)
        
        print(f"📊 Source topic watermarks: low={low_offset}, high={high_offset}")
        print(f"📈 Total tickets in source: {high_offset - low_offset}")
        
        if high_offset == low_offset:
            print("❌ No tickets in source topic!")
            print("💡 File some tickets through customer portal first")
            return False
        
        # Check recent messages
        consumer.assign([TopicPartition(source_topic, 0, max(0, high_offset - 5))])
        
        print("👂 Checking last 5 tickets...")
        recent_tickets = 0
        
        for _ in range(10):  # Try up to 10 polls
            msg = consumer.poll(1.0)
            if msg is None:
                break
            if msg.error():
                continue
                
            try:
                value = json.loads(msg.value().decode('utf-8'))
                recent_tickets += 1
                
                print(f"✅ Recent ticket: {value.get('subject', 'No subject')[:50]}...")
                
            except Exception as e:
                print(f"⚠️  Failed to parse ticket: {e}")
                
        print(f"📋 Found {recent_tickets} recent tickets for Flink to process")
        return recent_tickets > 0
        
    except Exception as e:
        print(f"❌ Error checking source topic: {e}")
        return False
    finally:
        consumer.close()

if __name__ == "__main__":
    print("🛠️  Flink Ticket Summary Debug Tool\n")
    
    print("=== Step 1: Check Source Topic ===")
    has_source_data = check_source_tickets()
    print()
    
    print("=== Step 2: Check Flink Output Topic ===") 
    flink_working = check_flink_ticket_summary()
    print()
    
    print("=== Summary ===")
    if flink_working:
        print("🎉 SUCCESS: Flink ticket summary is working!")
        print("   ✅ Flink is processing tickets and producing summaries")
        print("   ✅ Consumer should be receiving and showing toasts")
        
    elif has_source_data:
        print("⏳ PARTIAL: Tickets exist but no Flink output yet")
        print("   ✅ Source tickets found") 
        print("   ⏰ Wait 5+ minutes for Flink tumbling window")
        print("   🔧 Check Flink SQL job status in Confluent Cloud")
        
    else:
        print("🚀 SETUP NEEDED: File tickets to test Flink")
        print("   1. Open customer portal: http://localhost:8000/customer")
        print("   2. Login with: sarah@acmecorp.com / demo123")
        print("   3. File 2-3 support tickets with different subjects")
        print("   4. Wait 5+ minutes for Flink window")
        print("   5. Run this script again")
        
    print("\n🔗 Manual test: Click '📋 Summary' button in dashboard")
    print("🌐 Dashboard: http://localhost:8000")