#!/usr/bin/env python3
"""
Direct test of async database operations to identify where the Kafka pipeline breaks.
"""

import asyncio
import sys
from pathlib import Path

# Add the project root to sys.path
sys.path.insert(0, str(Path(__file__).parent))

async def test_async_pipeline():
    """Test the complete async pipeline that should produce Kafka events."""
    
    print("🔧 TESTING ASYNC DATABASE PIPELINE")
    print("=" * 50)
    
    try:
        from dashboard.async_db import AsyncDatabase
        
        # Test 1: Customer lookup
        print("1️⃣ Testing customer lookup...")
        customer = await AsyncDatabase.get_customer("cust_042")
        if customer:
            print(f"✅ Customer found: {customer['name']} ({customer['email']})")
        else:
            print("❌ Customer cust_042 not found - this is the issue!")
            return False
        
        # Test 2: Ticket creation with customer return
        print("\n2️⃣ Testing ticket creation...")
        result = await AsyncDatabase.create_ticket_fast(
            customer_id="cust_042",
            subject="Pipeline test ticket",
            message="Testing the async pipeline",
            severity="medium"
        )
        
        print(f"📊 Ticket creation result: {result}")
        
        if result["success"]:
            print(f"✅ Ticket created: ID {result['ticket_id']}")
            if result["customer"]:
                print(f"✅ Customer data returned: {result['customer']['name']}")
                print("🎯 This means Kafka event SHOULD be produced")
                return True
            else:
                print("❌ Customer data is None - Kafka event will be SKIPPED")
                print("🔍 This is why no events are reaching Kafka")
                return False
        else:
            print(f"❌ Ticket creation failed: {result}")
            return False
            
    except Exception as e:
        print(f"❌ Pipeline test failed: {e}")
        import traceback
        traceback.print_exc()
        return False

async def test_kafka_producer_directly():
    """Test Kafka producer directly."""
    
    print("\n⚡ TESTING KAFKA PRODUCER DIRECTLY")
    print("=" * 50)
    
    try:
        from dashboard.async_db import AsyncKafkaProducer
        from config.settings import TOPICS
        
        # Create a test event
        test_event = {
            "customer_id": "cust_042",
            "name": "Alex Thompson", 
            "event_type": "support_ticket",
            "subject": "Direct Kafka test",
            "severity": "low"
        }
        
        print(f"📤 Attempting to produce test event to {TOPICS['support']}")
        
        await AsyncKafkaProducer.produce_event(
            topic=TOPICS["support"],
            key="cust_042",
            value=test_event,
            headers=[(b"test", b"direct_producer_test")]
        )
        
        print("✅ Kafka producer test completed (no exceptions)")
        print("🔍 Check Kafka metrics to see if event was produced")
        return True
        
    except Exception as e:
        print(f"❌ Kafka producer test failed: {e}")
        import traceback
        traceback.print_exc()
        return False

async def main():
    """Main test function."""
    
    print("🧪 ASYNC PIPELINE DIAGNOSTIC")
    print("=" * 60)
    
    # Test the complete pipeline
    pipeline_success = await test_async_pipeline()
    
    if pipeline_success:
        print("\n🎉 Pipeline should work - customer data is available")
        
        # Test Kafka producer directly
        kafka_success = await test_kafka_producer_directly()
        
        if kafka_success:
            print("\n✅ SOLUTION: Both pipeline and Kafka producer work")
            print("🔧 The issue might be in server restart - try restarting server")
        else:
            print("\n❌ ISSUE: Kafka producer is failing")
    else:
        print("\n❌ ISSUE: Customer lookup failing in async database")
        print("🔧 This explains why no Kafka events are produced")

if __name__ == "__main__":
    asyncio.run(main())