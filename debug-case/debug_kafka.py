#!/usr/bin/env python3
"""
Kafka Event Publishing Debug Tool

This script helps debug why events aren't being published to Kafka topics.
"""

import asyncio
import sys
import json
from pathlib import Path
from datetime import datetime, timezone

# Add project root to path
project_root = Path(__file__).parent
sys.path.insert(0, str(project_root))

async def test_kafka_publish():
    """Test Kafka publishing directly."""
    print("🔍 Testing Kafka Event Publishing")
    print("=" * 40)
    
    try:
        # Test 1: Import and check async database
        print("1. Testing async database...")
        from dashboard.async_db import AsyncDatabase, AsyncKafkaProducer
        
        # Initialize database
        from dashboard.async_db import db_pool
        db_pool.ensure_initialized()
        
        # Get test customer
        customer = await AsyncDatabase.get_customer("cust_001")
        if not customer:
            print("   ❌ No test customer found")
            return False
        
        print(f"   ✅ Found customer: {customer['name']}")
        
        # Test 2: Check TOPICS configuration
        print("\n2. Checking TOPICS configuration...")
        from config.settings import TOPICS
        print(f"   ✅ Support topic: {TOPICS.get('support', 'NOT FOUND')}")
        print(f"   ✅ Orders topic: {TOPICS.get('orders', 'NOT FOUND')}")
        print(f"   ✅ Risk scores topic: {TOPICS.get('risk_scores', 'NOT FOUND')}")
        
        # Test 3: Check Kafka config
        print("\n3. Checking Kafka configuration...")
        from config.settings import get_kafka_config
        kafka_config = get_kafka_config()
        print(f"   ✅ Bootstrap servers: {kafka_config.get('bootstrap.servers', 'NOT SET')}")
        print(f"   ✅ Security protocol: {kafka_config.get('security.protocol', 'NOT SET')}")
        
        # Test 4: Test direct Kafka produce
        print("\n4. Testing direct Kafka produce...")
        test_event = {
            "customer_id": "cust_001",
            "name": customer["name"],
            "event_type": "support_ticket",
            "subject": "Debug test ticket",
            "severity": "medium",
            "timestamp": datetime.now(timezone.utc).isoformat()
        }
        
        support_topic = TOPICS.get("support")
        if not support_topic:
            print("   ❌ Support topic not configured")
            return False
        
        print(f"   📤 Publishing to topic: {support_topic}")
        
        # Use the async Kafka producer
        await AsyncKafkaProducer.produce_event(
            topic=support_topic,
            key="cust_001",
            value=test_event,
            headers=[
                ("test", b"debug"),
                ("source", b"debug_tool")
            ]
        )
        
        print("   ✅ Event published successfully!")
        
        # Test 5: Check topic message count
        print("\n5. Checking topic message count...")
        from confluent_kafka import Consumer, TopicPartition
        
        consumer_config = get_kafka_config()
        consumer_config["group.id"] = f"debug-consumer-{int(datetime.now().timestamp())}"
        consumer = Consumer(consumer_config)
        
        try:
            tp = TopicPartition(support_topic, 0)
            low, high = consumer.get_watermark_offsets(tp, timeout=5)
            print(f"   ✅ Topic {support_topic}: {high - low} messages (low: {low}, high: {high})")
            
            if high > low:
                print("   ✅ Messages exist in topic!")
            else:
                print("   ⚠️  No messages in topic yet")
        except Exception as e:
            print(f"   ⚠️  Could not check topic: {e}")
        finally:
            consumer.close()
        
        return True
        
    except Exception as e:
        print(f"   ❌ Error: {e}")
        import traceback
        traceback.print_exc()
        return False

async def test_full_pipeline():
    """Test the full ticket filing pipeline."""
    print("\n🔬 Testing Full Ticket Pipeline")
    print("=" * 40)
    
    try:
        # Test the actual API endpoint logic
        print("1. Testing async database ticket creation...")
        from dashboard.async_db import AsyncDatabase
        
        result = await AsyncDatabase.create_ticket_fast(
            customer_id="cust_001",
            subject="Debug pipeline test",
            message="Testing the full pipeline",
            severity="medium"
        )
        
        if result["success"]:
            print(f"   ✅ Ticket created: ID {result['ticket_id']}")
        else:
            print(f"   ❌ Ticket creation failed: {result}")
            return False
        
        # Test Kafka event publishing
        print("\n2. Testing Kafka event publishing...")
        customer = result["customer"]
        
        if not customer:
            print("   ❌ No customer data returned")
            return False
        
        from dashboard.server import _produce_kafka_event_async
        
        # This is the same call made in the API
        await _produce_kafka_event_async("cust_001", customer, {
            "event_type": "support_ticket",
            "subject": "Debug pipeline test",
            "severity": "medium",
            "ticket_id": f"TKT-{result['ticket_id']}"
        })
        
        print("   ✅ Pipeline completed successfully!")
        return True
        
    except Exception as e:
        print(f"   ❌ Pipeline error: {e}")
        import traceback
        traceback.print_exc()
        return False

async def check_environment():
    """Check environment configuration."""
    print("\n⚙️  Checking Environment")
    print("=" * 40)
    
    # Check .env file
    env_file = Path(__file__).parent / ".env"
    if env_file.exists():
        print("   ✅ .env file found")
        
        # Check for required variables
        content = env_file.read_text()
        required_vars = [
            "KAFKA_BOOTSTRAP_SERVERS",
            "KAFKA_SASL_USERNAME", 
            "KAFKA_SASL_PASSWORD"
        ]
        
        for var in required_vars:
            if var in content and f"{var}=" in content:
                print(f"   ✅ {var} is set")
            else:
                print(f"   ❌ {var} is missing!")
        
    else:
        print("   ❌ .env file not found!")
    
    # Check Flink mode
    import os
    flink_enabled = os.getenv("FLINK_ENABLED", "false").lower() == "true"
    print(f"   📊 Flink mode: {'ENABLED' if flink_enabled else 'DISABLED (local fallback)'}")

async def main():
    """Run all diagnostic tests."""
    print("🩺 RevenueOS Kafka Event Publishing Diagnostics")
    print("=" * 50)
    
    # Check environment first
    await check_environment()
    
    # Test Kafka publishing
    kafka_ok = await test_kafka_publish()
    
    if kafka_ok:
        # Test full pipeline
        pipeline_ok = await test_full_pipeline()
        
        if pipeline_ok:
            print("\n🎉 All tests passed!")
            print("📋 Recommendations:")
            print("   - Check the employee dashboard for risk events")
            print("   - Monitor WebSocket connections for live updates")
            print("   - File a ticket via the customer portal to see events flow")
            return 0
        else:
            print("\n❌ Pipeline test failed")
            return 1
    else:
        print("\n❌ Kafka publishing failed")
        print("\n🔧 Troubleshooting steps:")
        print("   1. Check .env file has correct Kafka credentials")
        print("   2. Verify Confluent Cloud cluster is running") 
        print("   3. Check topics exist in Confluent Cloud UI")
        print("   4. Verify network connectivity to Confluent Cloud")
        return 1

if __name__ == "__main__":
    exit_code = asyncio.run(main())