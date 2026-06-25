#!/usr/bin/env python3
"""
Test the manual trigger API to see AI summarization
"""

import requests
import json

def test_manual_trigger():
    """Test the manual trigger API"""
    
    print("📋 Testing Manual Trigger API")
    print("=" * 40)
    
    # Test the manual trigger endpoint
    try:
        response = requests.post(
            "http://localhost:8000/api/flink/trigger-summary",
            headers={"Content-Type": "application/json"},
            timeout=30
        )
        
        print(f"🌐 API Response Status: {response.status_code}")
        
        if response.status_code == 200:
            result = response.json()
            print(f"✅ Manual trigger successful!")
            print(f"📊 Result:")
            print(json.dumps(result, indent=2))
            
            if result.get("success"):
                print(f"\n🤖 AI Summary Generated:")
                print(f"   Tickets: {result.get('ticket_count', 0)}")
                print(f"   Summary: {result.get('summary', 'No summary')}")
                print(f"   Source: {result.get('source', 'Unknown')}")
            else:
                print(f"❌ Trigger failed: {result.get('message', 'Unknown error')}")
                
        else:
            print(f"❌ HTTP Error {response.status_code}: {response.text}")
            
    except requests.exceptions.ConnectionError:
        print("❌ Connection failed - is the server running?")
        print("💡 Start server: python dashboard/server.py")
        
    except Exception as e:
        print(f"❌ Error: {e}")

def test_flexible_trigger():
    """Test the flexible trigger with wider time window"""
    
    print(f"\n📋 Testing Flexible Trigger (last 24 hours)")
    print("=" * 50)
    
    try:
        response = requests.post(
            "http://localhost:8000/api/flink/trigger-summary-flexible",
            headers={"Content-Type": "application/json"},
            json={"minutes_ago": 1440},  # 24 hours
            timeout=30
        )
        
        print(f"🌐 Flexible API Response Status: {response.status_code}")
        
        if response.status_code == 200:
            result = response.json()
            print(f"✅ Flexible trigger successful!")
            print(f"📊 Result:")
            print(json.dumps(result, indent=2))
            
        else:
            print(f"❌ HTTP Error {response.status_code}: {response.text}")
            
    except Exception as e:
        print(f"❌ Error: {e}")

if __name__ == "__main__":
    test_manual_trigger()
    test_flexible_trigger()