#!/usr/bin/env python3
"""
Test Flink ticket summary functionality
"""
import json
import time
from confluent_kafka import Consumer, KafkaError
from config.settings import get_kafka_config

def check_summary_topic():
    """Check if support.tickets.summary topic exists and has data"""
    print("📋 CHECKING TICKET SUMMARY TOPIC")
    print("=" * 60)
    
    try:
        config = get_kafka_config()
        config["group.id"] = f"debug-summary-{int(time.time())}"
        config["auto.offset.reset"] = "earliest"
        config["enable.auto.commit"] = False
        
        consumer = Consumer(config)
        consumer.subscribe(["support.tickets.summary"])
        
        summaries = []
        timeout_count = 0
        
        print("📖 Reading ticket summaries from Flink...")
        
        while len(summaries) < 10 and timeout_count < 10:
            msg = consumer.poll(1.0)
            
            if msg is None:
                timeout_count += 1
                continue
                
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    timeout_count += 1
                else:
                    print(f"❌ Error: {msg.error()}")
                continue
            
            try:
                raw_value = msg.value()
                if raw_value:
                    # Handle schema registry format
                    if len(raw_value) > 5 and raw_value[0] == 0x00:
                        value = json.loads(raw_value[5:].decode('utf-8'))
                    else:
                        value = json.loads(raw_value.decode('utf-8'))
                    
                    summaries.append({
                        "offset": msg.offset(),
                        "ticket_count": value.get("ticket_count"),
                        "subjects": value.get("subjects"),
                        "window_start": value.get("window_start"), 
                        "window_end": value.get("window_end"),
                        "severities": value.get("severities"),
                    })
                    
            except Exception as e:
                print(f"❌ Failed to decode offset {msg.offset()}: {e}")
        
        consumer.close()
        
        if summaries:
            print(f"\n✅ FOUND {len(summaries)} TICKET SUMMARIES:")
            print("=" * 60)
            
            for i, summary in enumerate(summaries):
                print(f"\n📋 Summary {i+1}:")
                print(f"   Tickets: {summary['ticket_count']}")
                print(f"   Window: {summary['window_start']} → {summary['window_end']}")
                print(f"   Severities: {summary['severities']}")
                print(f"   Subjects: {summary['subjects'][:100]}...")
                
            print(f"\n🎯 LATEST SUMMARY:")
            latest = summaries[-1]
            print(f"   📊 {latest['ticket_count']} tickets in 5-minute window")
            print(f"   🔥 Severities: {latest['severities']}")
            print(f"   📝 Topics: {latest['subjects']}")
            
        else:
            print("❌ No ticket summaries found")
            print("💡 This means either:")
            print("   1. Flink summary query is not running")
            print("   2. No tickets filed in 5-minute windows yet")
            print("   3. support.tickets.summary topic doesn't exist")
            
            return False
            
        return True
            
    except Exception as e:
        print(f"❌ Error checking summary topic: {e}")
        return False

def fire_multiple_events_for_summary():
    """Fire multiple events to trigger 5-minute summary"""
    print("\n🚀 FIRING MULTIPLE EVENTS FOR SUMMARY TEST")
    print("=" * 60)
    
    import subprocess
    import sys
    
    # Fire events 3 times to ensure we have enough for a good summary
    for i in range(3):
        print(f"\n📨 Batch {i+1}/3:")
        try:
            result = subprocess.run([sys.executable, "fire_test_events.py"], 
                                  capture_output=True, text=True, timeout=30)
            if result.returncode == 0:
                print(f"✅ Batch {i+1} completed successfully")
            else:
                print(f"❌ Batch {i+1} failed: {result.stderr}")
        except subprocess.TimeoutExpired:
            print(f"⏰ Batch {i+1} timed out")
        except Exception as e:
            print(f"❌ Batch {i+1} error: {e}")
        
        # Small delay between batches
        time.sleep(2)
    
    print(f"\n✅ Fired 3 batches of events (15 total tickets)")
    print(f"⏰ Flink should create summary within 5 minutes")

if __name__ == "__main__":
    print("🔍 FLINK TICKET SUMMARY TEST")
    print("=" * 60)
    
    # Check if summaries already exist
    has_summaries = check_summary_topic()
    
    if not has_summaries:
        print("\n🎯 NO SUMMARIES FOUND - FIRING MORE EVENTS")
        fire_multiple_events_for_summary()
        
        print(f"\n⏰ Wait 5-6 minutes, then run this script again to see summaries")
        print(f"💡 Or check Confluent Cloud Flink SQL workspace for summary query status")
    else:
        print(f"\n🎉 FLINK TICKET SUMMARIES ARE WORKING!")
        print(f"💡 Your server should be consuming these and showing AI summaries")
        print(f"🌐 Check employee dashboard: http://localhost:8000/employee")