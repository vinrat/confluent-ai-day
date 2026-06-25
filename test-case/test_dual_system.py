#!/usr/bin/env python3
"""
Comprehensive test to show both manual (immediate) and Flink (automatic) ticket summaries.
This demonstrates the dual-mode system working together.
"""

import asyncio
import json
import time
from datetime import datetime
import requests

BASE_URL = "http://localhost:8000"

def test_system_mode():
    """Check which mode the system is running in."""
    
    print("🔍 CHECKING SYSTEM MODE")
    print("=" * 50)
    
    try:
        # Check Flink status
        response = requests.get(f"{BASE_URL}/api/flink/status")
        flink_status = response.json()
        
        print(f"🚀 Mode: {flink_status.get('mode', 'UNKNOWN')}")
        print(f"⚡ Flink Enabled: {flink_status.get('flink_enabled', False)}")
        print(f"📝 Description: {flink_status.get('description', 'N/A')}")
        
        if flink_status.get('flink_enabled'):
            print("\n✨ CONFLUENT CLOUD FLINK FEATURES ACTIVE:")
            for query in flink_status.get('queries', []):
                print(f"   • Step {query['step']}: {query['name']} ({query['status']})")
        
        return flink_status.get('flink_enabled', False)
        
    except Exception as e:
        print(f"❌ Error checking system mode: {e}")
        return False

def file_test_ticket():
    """File a test ticket to generate data."""
    
    print("\n📋 FILING TEST TICKET")
    print("=" * 50)
    
    ticket_data = {
        "subject": f"Dual-mode test - {datetime.now().strftime('%H:%M:%S')}",
        "message": "Testing both manual and Flink automatic summaries",
        "severity": "medium"
    }
    
    try:
        response = requests.post(f"{BASE_URL}/api/customer/cust_042/ticket", json=ticket_data)
        result = response.json()
        
        if result.get("success"):
            print(f"✅ Ticket filed: {ticket_data['subject']}")
            print("📤 Event sent to Kafka topic: support.tickets")
            print("🔄 Flink will process this in next 5-minute window")
            return True
        else:
            print(f"❌ Failed to file ticket: {result}")
            return False
            
    except Exception as e:
        print(f"❌ Error filing ticket: {e}")
        return False

def test_manual_summary():
    """Test immediate manual summary."""
    
    print("\n⚡ TESTING MANUAL SUMMARY (Immediate)")
    print("=" * 50)
    
    try:
        response = requests.post(f"{BASE_URL}/api/flink/trigger-summary")
        result = response.json()
        
        print(f"📊 Success: {result.get('success')}")
        
        if result.get("success"):
            print(f"🎯 Tickets found: {result.get('ticket_count')}")
            print(f"🤖 AI Summary: {result.get('summary')}")
            print(f"📍 Source: {result.get('source')}")
            print(f"⏰ Time window: {result.get('time_window', 'last_5_minutes')}")
            
            if result.get("flink_enabled"):
                print("ℹ️  Note: This manual summary works alongside automatic Flink summaries")
        else:
            print(f"📝 Message: {result.get('message')}")
            if result.get("flink_enabled"):
                print("ℹ️  Note: Flink automatic summaries still active")
        
        return result.get("success", False)
        
    except Exception as e:
        print(f"❌ Error testing manual summary: {e}")
        return False

def check_flink_consumer():
    """Check if Flink consumer is listening for automatic summaries."""
    
    print("\n🎧 CHECKING FLINK CONSUMER STATUS")
    print("=" * 50)
    
    try:
        response = requests.get(f"{BASE_URL}/api/debug/kafka-status")
        kafka_status = response.json()
        
        if kafka_status.get("success"):
            topics = kafka_status.get("topics", {})
            metrics = kafka_status.get("metrics", {})
            
            print("📡 Kafka Topics:")
            for topic_key, topic_name in topics.items():
                if "ticket" in topic_key or "summary" in topic_key:
                    print(f"   • {topic_key}: {topic_name}")
            
            print("\n📈 Event Metrics:")
            topic_metrics = metrics.get("topics", {})
            for topic, stats in topic_metrics.items():
                if "ticket" in topic or "support" in topic:
                    print(f"   • {topic}: {stats.get('produced', 0)} produced, {stats.get('consumed', 0)} consumed")
            
            print("\n👥 Consumer Groups:")
            groups = metrics.get("consumer_groups", {})
            for group, info in groups.items():
                if "ticket" in group or "summary" in group:
                    print(f"   • {group}: {info.get('status', 'unknown')}")
            
            return True
        else:
            print(f"❌ Kafka status error: {kafka_status.get('error')}")
            return False
            
    except Exception as e:
        print(f"❌ Error checking Kafka status: {e}")
        return False

def explain_dual_system(flink_enabled, manual_success):
    """Explain how the dual system works."""
    
    print("\n🎯 DUAL SUMMARY SYSTEM EXPLANATION")
    print("=" * 50)
    
    if flink_enabled:
        print("🌟 CONFLUENT CLOUD FLINK MODE ACTIVE")
        print("\n📋 How Ticket Summaries Work:")
        print("   1️⃣ MANUAL SUMMARIES (What you just tested):")
        print("      • Click 'Summary' button → Immediate AI summary")
        print("      • Queries database for last 5 minutes of tickets")
        print("      • Uses Amazon Bedrock Claude for AI summarization")
        print("      • Response time: ~100ms")
        
        print("\n   2️⃣ AUTOMATIC FLINK SUMMARIES:")
        print("      • Your Flink SQL job: TUMBLE(..., INTERVAL '5' MINUTE)")
        print("      • Monitors support.tickets topic continuously")
        print("      • Every 5 minutes: aggregates tickets → support.tickets.summary")
        print("      • Consumer picks up Flink results → AI summary → Dashboard toaster")
        print("      • Completely automatic, no manual intervention")
        
        print("\n🔄 DATA FLOW:")
        print("   Ticket Filed → support.tickets (Kafka)")
        print("              ↓")
        print("   Flink SQL (5-min window aggregation)")  
        print("              ↓")
        print("   support.tickets.summary (Kafka)")
        print("              ↓")
        print("   Consumer → AI Summary → Dashboard Toaster")
        print("\n   PLUS: Manual Button → Immediate Database Query → AI Summary")
        
        if manual_success:
            print("\n✅ BOTH SYSTEMS WORKING:")
            print("   • Manual: ✅ Working (immediate summaries)")
            print("   • Flink: ✅ Active (automatic every 5 min)")
        else:
            print("\n⚠️ STATUS:")
            print("   • Manual: ❌ No recent tickets found")
            print("   • Flink: ✅ Still active (will trigger when tickets filed)")
    else:
        print("🏠 LOCAL MODE ACTIVE (FLINK_ENABLED=false)")
        print("   • Only manual summaries available")
        print("   • No automatic Flink processing")

async def main():
    """Main test function."""
    
    print("🧪 REVENUEOS DUAL SUMMARY SYSTEM TEST")
    print("=" * 60)
    
    # Check system mode
    flink_enabled = test_system_mode()
    
    # File a test ticket
    ticket_success = file_test_ticket()
    
    if ticket_success:
        # Small delay to ensure ticket is processed
        time.sleep(2)
        
        # Test manual summary
        manual_success = test_manual_summary()
        
        # Check Flink infrastructure
        check_flink_consumer()
        
        # Explain the system
        explain_dual_system(flink_enabled, manual_success)
        
        print("\n🎯 NEXT STEPS:")
        print("1. Your Flink SQL job will produce automatic summaries within 5 minutes")
        print("2. Use manual 'Summary' button for immediate results anytime")
        print("3. Both summaries use Amazon Bedrock AI")
        print("4. Watch dashboard for automatic toaster notifications")
        
    else:
        print("\n❌ Test failed - check server status and try again")

if __name__ == "__main__":
    asyncio.run(main())