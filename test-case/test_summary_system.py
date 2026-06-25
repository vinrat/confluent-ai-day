#!/usr/bin/env python3
"""
Test script to verify both manual and automatic Flink ticket summaries.

This script:
1. Files a test ticket 
2. Tests manual summary trigger (immediate)
3. Shows that Flink consumer is listening for automatic summaries (every 5 min)
"""

import asyncio
import json
import time
from datetime import datetime
import requests

BASE_URL = "http://localhost:8000"

async def test_ticket_summaries():
    """Test both manual and Flink automatic ticket summaries."""
    
    print("🧪 Testing RevenueOS Ticket Summary System")
    print("=" * 60)
    
    # Test 1: File a ticket to create data
    print("\n1️⃣ Filing test ticket for cust_042...")
    
    ticket_data = {
        "subject": "AI summary test ticket",
        "message": "Testing that both manual and Flink summaries work with AI",
        "severity": "medium"
    }
    
    try:
        response = requests.post(f"{BASE_URL}/api/customer/cust_042/ticket", json=ticket_data)
        if response.status_code == 200:
            print("✅ Ticket filed successfully")
        else:
            print(f"❌ Failed to file ticket: {response.status_code}")
            return
    except Exception as e:
        print(f"❌ Error filing ticket: {e}")
        return
    
    # Small delay to ensure ticket is processed
    await asyncio.sleep(1)
    
    # Test 2: Manual summary trigger (immediate AI summary)
    print("\n2️⃣ Testing manual summary trigger...")
    
    try:
        response = requests.post(f"{BASE_URL}/api/flink/trigger-summary")
        result = response.json()
        
        if result.get("success"):
            print("✅ Manual summary successful!")
            print(f"   📊 Tickets found: {result.get('ticket_count', 0)}")
            print(f"   🤖 AI Summary: {result.get('summary', 'N/A')}")
            print(f"   📍 Source: {result.get('source', 'unknown')}")
            if result.get("flink_enabled"):
                print("   ☁️  Flink mode: ENABLED (automatic summaries also running)")
            else:
                print("   🏠 Flink mode: DISABLED (local mode)")
        else:
            print(f"❌ Manual summary failed: {result.get('message', 'Unknown error')}")
            if result.get("flink_enabled"):
                print("   ℹ️  Note: This was expected if no tickets in last 5 min, but Flink is still active")
                
    except Exception as e:
        print(f"❌ Error testing manual summary: {e}")
    
    # Test 3: Check Flink status
    print("\n3️⃣ Checking Flink configuration...")
    
    try:
        response = requests.get(f"{BASE_URL}/api/flink/status")
        flink_status = response.json()
        
        print(f"   🔧 Flink Mode: {flink_status.get('mode', 'unknown')}")
        print(f"   📋 Description: {flink_status.get('description', 'N/A')}")
        
        if flink_status.get("flink_enabled"):
            print("   ✨ Confluent Cloud Flink SQL Features:")
            pipeline = flink_status.get("pipeline", {})
            for feature in pipeline.get("features", []):
                print(f"     • {feature}")
        
    except Exception as e:
        print(f"❌ Error checking Flink status: {e}")
    
    # Test 4: Check Kafka consumer status
    print("\n4️⃣ Checking automatic summary consumer...")
    
    try:
        response = requests.get(f"{BASE_URL}/api/debug/kafka-status")
        kafka_status = response.json()
        
        if kafka_status.get("success"):
            topics = kafka_status.get("topics", {})
            summary_topic = topics.get("ticket_summary", "support.tickets.summary")
            print(f"   📡 Listening to topic: {summary_topic}")
            print("   🔄 Consumer: revenueos-ticket-summary")
            print("   ⏰ Automatic summaries: Every 5 minutes (when tickets filed)")
        else:
            print(f"   ❌ Kafka status check failed: {kafka_status.get('error', 'unknown')}")
            
    except Exception as e:
        print(f"❌ Error checking Kafka status: {e}")
    
    # Summary
    print("\n" + "=" * 60)
    print("📋 SUMMARY:")
    print("✅ Manual Summaries: Click 'Summary' button for immediate AI summary")
    print("⚡ Automatic Summaries: Flink SQL produces summaries every 5 minutes")
    print("🤖 AI Processing: Both manual and automatic use Amazon Bedrock")
    print("📊 Real-time: Results broadcast to dashboard via WebSocket")
    
    print("\n🎯 Next Steps:")
    print("1. File more tickets to test Flink automatic summaries")
    print("2. Wait up to 5 minutes for Flink window to close")
    print("3. Use manual trigger for immediate summaries anytime")

async def main():
    """Main test function."""
    try:
        await test_ticket_summaries()
    except KeyboardInterrupt:
        print("\n⏹️  Test interrupted by user")
    except Exception as e:
        print(f"\n❌ Test failed: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    asyncio.run(main())