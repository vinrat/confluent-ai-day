#!/usr/bin/env python3
"""
Debug why tickets aren't reaching Kafka when filed through customer portal
"""

import requests
import json
import time

def test_ticket_filing_with_kafka():
    """Test filing a ticket through the API to see if it reaches Kafka"""
    
    print("🎫 Testing Ticket Filing → Kafka Pipeline")
    print("=" * 50)
    
    # Login first
    login_data = {
        "email": "vinodkumar.senrayar@gmail.com",  # Sarah Chen's email from database
        "password": "demo123"
    }
    
    try:
        # Login
        login_response = requests.post(
            "http://localhost:8000/api/auth/login",
            json=login_data,
            timeout=10
        )
        
        if login_response.status_code != 200:
            print(f"❌ Login failed: {login_response.status_code}")
            print(login_response.text)
            return
            
        login_result = login_response.json()
        if not login_result.get("success"):
            print(f"❌ Login failed: {login_result}")
            return
            
        customer = login_result["customer"]
        customer_id = customer["id"]
        print(f"✅ Logged in as: {customer['name']} (ID: {customer_id})")
        
        # File a ticket
        ticket_data = {
            "subject": "Kafka debugging test ticket",
            "message": "This ticket should trigger Kafka production and Flink processing",
            "severity": "high"
        }
        
        print(f"\n📝 Filing ticket through API:")
        print(f"   Subject: {ticket_data['subject']}")
        print(f"   Severity: {ticket_data['severity']}")
        
        ticket_response = requests.post(
            f"http://localhost:8000/api/customer/{customer_id}/ticket",
            json=ticket_data,
            timeout=30
        )
        
        print(f"\n📋 Ticket API Response:")
        print(f"   Status: {ticket_response.status_code}")
        
        if ticket_response.status_code == 200:
            result = ticket_response.json()
            print(f"   Success: {result.get('success')}")
            print(f"   Message: {result.get('message')}")
            
            if result.get("success"):
                print(f"\n⏳ Waiting 10 seconds for async Kafka production...")
                time.sleep(10)
                
                # Now check if it reached Kafka
                print(f"\n🔍 Checking if ticket reached Kafka...")
                
                # Check Kafka debug endpoint
                debug_response = requests.get(
                    "http://localhost:8000/api/debug/kafka-status",
                    auth=("admin", "demo123"),  # Basic auth
                    timeout=10
                )
                
                if debug_response.status_code == 200:
                    debug_result = debug_response.json()
                    metrics = debug_result.get("metrics", {})
                    
                    print(f"📊 Kafka Metrics:")
                    print(f"   Produced Count: {metrics.get('produced_count', 0)}")
                    print(f"   Consumed Count: {metrics.get('consumed_count', 0)}")
                    
                    topics = metrics.get("topics", {})
                    support_topic = topics.get("support.tickets.clean", {})
                    print(f"   Support Topic Produced: {support_topic.get('produced', 0)}")
                    
                    if metrics.get('produced_count', 0) > 0:
                        print(f"✅ Ticket reached Kafka successfully!")
                    else:
                        print(f"❌ Ticket did NOT reach Kafka")
                        print(f"💡 Check server logs for Kafka production errors")
                else:
                    print(f"❌ Failed to get debug info: {debug_response.status_code}")
                    
            else:
                print(f"❌ Ticket filing failed: {result}")
                
        else:
            print(f"❌ Ticket API failed: {ticket_response.status_code}")
            print(ticket_response.text)
            
    except Exception as e:
        print(f"❌ Error: {e}")

if __name__ == "__main__":
    test_ticket_filing_with_kafka()