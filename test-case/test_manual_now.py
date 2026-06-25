#!/usr/bin/env python3
"""
Test script to file a ticket and immediately test manual summary.
This will help diagnose the manual trigger issue.
"""

import requests
import json
import time
from datetime import datetime

BASE_URL = "http://localhost:8000"

def test_manual_trigger():
    """File a ticket and test manual trigger immediately."""
    
    print("🧪 Testing Manual Trigger Issue")
    print("=" * 40)
    
    # Step 1: Check if server is running
    print("\n1️⃣ Checking server status...")
    try:
        response = requests.get(f"{BASE_URL}/api/flink/summary-status")
        if response.status_code == 200:
            status = response.json()
            print(f"✅ Server running - Flink enabled: {status['summary_system']['flink_enabled']}")
        else:
            print(f"❌ Server responded with status {response.status_code}")
            return
    except Exception as e:
        print(f"❌ Server not accessible: {e}")
        print("💡 Make sure server is running: docker-compose up or python dashboard/server.py")
        return
    
    # Step 2: File a test ticket
    print("\n2️⃣ Filing test ticket...")
    
    ticket_data = {
        "subject": f"Manual trigger test - {datetime.now().strftime('%H:%M:%S')}",
        "message": "Testing manual summary trigger functionality",
        "severity": "medium"
    }
    
    try:
        response = requests.post(f"{BASE_URL}/api/customer/cust_042/ticket", json=ticket_data)
        result = response.json()
        
        if result.get("success"):
            print(f"✅ Ticket filed: {ticket_data['subject']}")
        else:
            print(f"❌ Failed to file ticket: {result}")
            return
            
    except Exception as e:
        print(f"❌ Error filing ticket: {e}")
        return
    
    # Small delay to ensure processing
    time.sleep(2)
    
    # Step 3: Test manual trigger immediately
    print("\n3️⃣ Testing manual summary trigger...")
    
    try:
        response = requests.post(f"{BASE_URL}/api/flink/trigger-summary")
        result = response.json()
        
        print(f"📊 Manual trigger result:")
        print(f"   Success: {result.get('success')}")
        print(f"   Message: {result.get('message')}")
        
        if result.get("success"):
            print(f"   Ticket count: {result.get('ticket_count')}")
            print(f"   AI Summary: {result.get('summary')}")
            print(f"   Source: {result.get('source')}")
        else:
            print(f"   Flink enabled: {result.get('flink_enabled')}")
            print(f"   Note: {result.get('note')}")
            
    except Exception as e:
        print(f"❌ Error testing manual trigger: {e}")
    
    # Step 4: Check ticket in database via API
    print("\n4️⃣ Checking tickets via API...")
    
    try:
        response = requests.get(f"{BASE_URL}/api/customer/cust_042/tickets")
        tickets = response.json()
        
        ticket_list = tickets.get("tickets", [])
        print(f"📋 Tickets found for cust_042: {len(ticket_list)}")
        
        for ticket in ticket_list[:3]:  # Show latest 3
            print(f"   • {ticket.get('subject')} (Created: {ticket.get('created_at')})")
            
    except Exception as e:
        print(f"❌ Error checking tickets: {e}")
    
    # Step 5: Try the flexible trigger with longer window
    print("\n5️⃣ Testing with 30-minute window...")
    
    try:
        flexible_data = {"minutes_ago": 30}
        response = requests.post(f"{BASE_URL}/api/flink/trigger-summary-flexible", json=flexible_data)
        result = response.json()
        
        if result.get("success"):
            print(f"✅ 30-minute window found {result.get('ticket_count')} tickets")
            print(f"   AI Summary: {result.get('summary')}")
        else:
            print(f"❌ Even 30-minute window failed: {result.get('message')}")
            
    except Exception as e:
        print(f"❌ Error with flexible trigger: {e}")
    
    print("\n" + "=" * 40)
    print("💡 NEXT STEPS:")
    print("1. If server isn't running: Start it first")
    print("2. If tickets aren't being created: Check customer cust_042 exists") 
    print("3. If tickets exist but trigger fails: Check timestamp format")
    print("4. For Flink summaries: Wait for 5-minute window or check Flink logs")

if __name__ == "__main__":
    test_manual_trigger()