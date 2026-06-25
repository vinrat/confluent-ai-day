#!/usr/bin/env python3
"""
Debug script to test ticket filing and Kafka event production
"""

import asyncio
import json
import sys
from pathlib import Path

# Add project root to path
project_root = Path(__file__).parent
sys.path.insert(0, str(project_root))

async def test_ticket_and_kafka():
    """Test ticket creation and Kafka event production."""
    
    print("🧪 Testing Ticket Filing & Kafka Events")
    print("=" * 50)
    
    try:
        # Test 1: Create a ticket
        print("1. Testing ticket creation...")
        from dashboard.async_db import AsyncDatabase
        
        result = await AsyncDatabase.create_ticket_fast(
            "cust_001",
            "Test ticket - debug script", 
            "This is a test ticket to debug Kafka events",
            "high"
        )
        
        if result["success"]:
            print(f"   ✅ Ticket created: ID {result['ticket_id']}")
            print(f"   Customer: {result['customer']['name']}")
        else:
            print(f"   ❌ Ticket creation failed: {result}")
            return False
        
        # Test 2: Test Kafka producer directly
        print("2. Testing Kafka producer...")
        from dashboard.async_db import AsyncKafkaProducer
        from config.settings import TOPICS
        
        test_event = {
            "customer_id": "cust_001",
            "name": "Sarah Chen",
            "event_type": "support_ticket",
            "subject": "Debug test ticket",
            "severity": "high",
            "timestamp": "2024-01-01T12:00:00Z"
        }
        
        await AsyncKafkaProducer.produce_event(
            TOPICS["support"], 
            "cust_001", 
            test_event
        )
        print("   ✅ Kafka event produced")
        
        # Test 3: Test full pipeline
        print("3. Testing full ticket pipeline...")
        from dashboard.server import _produce_kafka_event_async
        
        customer = result["customer"]
        event_data = {
            "event_type": "support_ticket",
            "subject": "Full pipeline test",
            "severity": "medium",
            "ticket_id": f"TKT-{result['ticket_id']}"
        }
        
        await _produce_kafka_event_async("cust_001", customer, event_data)
        print("   ✅ Full pipeline test completed")
        
        return True
        
    except Exception as e:
        print(f"❌ Test failed: {e}")
        import traceback
        traceback.print_exc()
        return False

async def test_kafka_config():
    """Test Kafka configuration."""
    print("4. Testing Kafka configuration...")
    
    try:
        from config.settings import get_kafka_config, TOPICS
        
        config = get_kafka_config()
        print(f"   Bootstrap servers: {config.get('bootstrap.servers', 'Not set')}")
        print(f"   Security protocol: {config.get('security.protocol', 'Not set')}")
        print(f"   Topics configured: {len(TOPICS)}")
        print(f"   Support topic: {TOPICS.get('support', 'Not found')}")
        
        return True
    except Exception as e:
        print(f"   ❌ Kafka config error: {e}")
        return False

async def main():
    """Main debug function."""
    print("🔍 RevenueOS Debug - Ticket & Kafka Events")
    
    # Test Kafka config first
    config_ok = await test_kafka_config()
    if not config_ok:
        print("❌ Kafka configuration issues found")
        return 1
    
    # Test ticket and Kafka
    success = await test_ticket_and_kafka()
    
    if success:
        print("\n✅ All tests passed! Ticket filing and Kafka events are working.")
        print("\n💡 Try filing a ticket in the customer portal and check server logs for:")
        print("   🚀 Producing to Kafka: topic=support.tickets")
        print("   ✅ Successfully produced to support.tickets")
        return 0
    else:
        print("\n❌ Tests failed. Check the errors above.")
        return 1

if __name__ == "__main__":
    sys.exit(asyncio.run(main()))