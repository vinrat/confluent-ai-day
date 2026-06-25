#!/usr/bin/env python3
"""
Fix Kafka production pipeline - corrected version.
"""

import asyncio
import sys
from pathlib import Path

# Add the project root to sys.path
sys.path.insert(0, str(Path(__file__).parent))

async def test_kafka_production():
    """Test Kafka production directly."""
    
    print("🧪 TESTING KAFKA PRODUCTION")
    print("=" * 40)
    
    try:
        from dashboard.async_db import AsyncDatabase, AsyncKafkaProducer
        from config.settings import TOPICS
        from datetime import datetime, timezone
        
        # Get customer data
        customer = await AsyncDatabase.get_customer("cust_042")
        if not customer:
            print("❌ Customer not found")
            return False
            
        print(f"✅ Customer: {customer['name']}")
        
        # Create complete event matching schema
        event = {
            "customer_id": "cust_042",
            "name": customer["name"],
            "email": customer["email"],
            "company": customer.get("company", ""),
            "plan": customer.get("plan", ""),
            "mrr": customer.get("mrr", 0),
            "event_type": "support_ticket",
            "ticket_id": "TKT-FIX-123",
            "subject": "Test ticket for Flink",
            "severity": "medium",
            "timestamp": datetime.now(timezone.utc).isoformat()
        }
        
        print(f"📋 Event: {event}")
        
        # Produce to Kafka
        await AsyncKafkaProducer.produce_event(
            topic=TOPICS["support"],
            key="cust_042", 
            value=event
        )
        
        print("✅ Event produced to Kafka!")
        return True
        
    except Exception as e:
        print(f"❌ Error: {e}")
        return False

async def main():
    success = await test_kafka_production()
    
    if success:
        print("\n🎉 KAFKA PRODUCTION WORKING!")
        print("Now test your Flink queries with this event.")
    else:
        print("\n❌ Still broken - check async database setup")

if __name__ == "__main__":
    asyncio.run(main())