#!/usr/bin/env python3
"""
Quick test for ticket filing and Kafka events
"""

import asyncio
import aiohttp
import json
import time

SERVER_URL = "http://localhost:8000"

async def test_ticket_filing():
    """Test filing a ticket through the API."""
    
    print("🧪 Testing Ticket Filing & Kafka Events")
    print("=" * 50)
    
    async with aiohttp.ClientSession() as session:
        
        # Test 1: Check debug endpoint
        print("1. Checking Kafka status...")
        try:
            async with session.get(f"{SERVER_URL}/api/debug/kafka-status") as resp:
                status = await resp.json()
                if status["success"]:
                    print(f"   ✅ Kafka config OK: {status['kafka_config']['bootstrap_servers']}")
                    print(f"   Topics: {len(status['topics'])}")
                    print(f"   Current metrics: {status['metrics']['produced_count']} events produced")
                else:
                    print(f"   ❌ Kafka config error: {status['error']}")
                    return False
        except Exception as e:
            print(f"   ❌ Failed to check status: {e}")
            return False
        
        # Test 2: File a ticket
        print("2. Filing test ticket...")
        ticket_data = {
            "subject": "Test ticket from debug script",
            "message": "This is a test ticket to verify Kafka events are working",
            "severity": "high"
        }
        
        try:
            async with session.post(f"{SERVER_URL}/api/customer/cust_001/ticket", json=ticket_data) as resp:
                result = await resp.json()
                if result["success"]:
                    print(f"   ✅ Ticket filed successfully: {result['message']}")
                else:
                    print(f"   ❌ Ticket filing failed: {result}")
                    return False
        except Exception as e:
            print(f"   ❌ Failed to file ticket: {e}")
            return False
        
        # Test 3: Wait and check metrics
        print("3. Checking if Kafka events were produced...")
        await asyncio.sleep(2)  # Give time for async processing
        
        try:
            async with session.get(f"{SERVER_URL}/api/debug/kafka-status") as resp:
                status = await resp.json()
                new_count = status['metrics']['produced_count']
                support_events = status['metrics']['topics'].get('support.tickets', {}).get('produced', 0)
                
                print(f"   📊 Total events produced: {new_count}")
                print(f"   📋 Support ticket events: {support_events}")
                
                if support_events > 0:
                    print("   ✅ Kafka events are being produced!")
                    return True
                else:
                    print("   ⚠️  No support ticket events found in metrics")
                    return False
                    
        except Exception as e:
            print(f"   ❌ Failed to check final metrics: {e}")
            return False

async def main():
    """Main test function."""
    success = await test_ticket_filing()
    
    if success:
        print("\n🎉 SUCCESS! Ticket filing and Kafka events are working.")
        print("\n💡 What happened:")
        print("   1. Ticket was created in database")
        print("   2. Kafka event was produced to support.tickets topic") 
        print("   3. Event should trigger risk computation and AI agents")
        print("\n🔍 Check the server logs for:")
        print("   📋 Filing ticket for customer cust_001")
        print("   🚀 Producing to Kafka: topic=support.tickets")
        print("   ✅ Successfully produced to support.tickets")
    else:
        print("\n❌ FAILED! Check the server logs and configuration.")
    
    return 0 if success else 1

if __name__ == "__main__":
    import sys
    sys.exit(asyncio.run(main()))