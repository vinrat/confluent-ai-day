#!/usr/bin/env python3
"""
Test script to verify Kafka event production when filing tickets.
This will help debug why support.tickets shows 0 produced events.
"""

import requests
import json
import time
from datetime import datetime

BASE_URL = "http://localhost:8000"

def check_initial_metrics():
    """Check initial Kafka metrics."""
    
    print("📊 CHECKING INITIAL KAFKA METRICS")
    print("=" * 50)
    
    response = requests.get(f"{BASE_URL}/api/debug/kafka-status")
    status = response.json()
    
    metrics = status.get("metrics", {})
    topics = metrics.get("topics", {})
    
    print(f"📈 Total produced: {metrics.get('produced_count', 0)}")
    print(f"📥 Total consumed: {metrics.get('consumed_count', 0)}")
    print(f"🎫 Support tickets produced: {topics.get('support.tickets', {}).get('produced', 0)}")
    print(f"🎫 Support tickets consumed: {topics.get('support.tickets', {}).get('consumed', 0)}")
    
    return topics.get('support.tickets', {}).get('produced', 0)

def file_test_ticket():
    """File a test ticket and check server logs."""
    
    print("\n📋 FILING TEST TICKET WITH DETAILED LOGGING")
    print("=" * 50)
    
    ticket_data = {
        "subject": f"Kafka event test - {datetime.now().strftime('%H:%M:%S')}",
        "message": "Testing if this ticket produces Kafka events",
        "severity": "high"  # Using high severity to ensure visibility
    }
    
    print(f"📝 Ticket subject: {ticket_data['subject']}")
    print(f"⚠️ Severity: {ticket_data['severity']}")
    
    response = requests.post(f"{BASE_URL}/api/customer/cust_042/ticket", json=ticket_data)
    result = response.json()
    
    print(f"📊 Server response: {result}")
    
    if result.get("success"):
        print("✅ Ticket API returned success")
        return True
    else:
        print(f"❌ Ticket API failed: {result}")
        return False

def check_metrics_after(initial_produced):
    """Check metrics after filing ticket."""
    
    print("\n📈 CHECKING METRICS AFTER TICKET FILING")
    print("=" * 50)
    
    # Wait a moment for async processing
    time.sleep(3)
    
    response = requests.get(f"{BASE_URL}/api/debug/kafka-status")
    status = response.json()
    
    metrics = status.get("metrics", {})
    topics = metrics.get("topics", {})
    
    new_produced = topics.get('support.tickets', {}).get('produced', 0)
    
    print(f"📈 Total produced before: {initial_produced}")
    print(f"📈 Total produced after: {new_produced}")
    print(f"📈 Difference: +{new_produced - initial_produced}")
    
    if new_produced > initial_produced:
        print("✅ SUCCESS: Kafka event was produced!")
        return True
    else:
        print("❌ FAILED: No new Kafka events produced")
        return False

def check_customer_exists():
    """Verify customer cust_042 exists."""
    
    print("\n👤 VERIFYING CUSTOMER EXISTS")
    print("=" * 50)
    
    response = requests.get(f"{BASE_URL}/api/customer/cust_042/tickets")
    tickets = response.json()
    
    print(f"📊 API Response: {tickets}")
    
    # If we get tickets (even empty array), customer exists
    if "tickets" in tickets:
        print("✅ Customer cust_042 exists (API accessible)")
        return True
    else:
        print("❌ Customer cust_042 may not exist")
        return False

def test_kafka_topic_counts():
    """Check actual topic message counts from Kafka."""
    
    print("\n📡 CHECKING ACTUAL KAFKA TOPIC COUNTS")
    print("=" * 50)
    
    response = requests.get(f"{BASE_URL}/api/kafka/topic-counts")
    counts = response.json()
    
    if "topics" in counts:
        topics = counts["topics"]
        for topic, info in topics.items():
            if "support" in topic or "ticket" in topic:
                messages = info.get("messages", 0)
                print(f"📋 {topic}: {messages} messages")
    else:
        print(f"❌ Error getting topic counts: {counts}")

def main():
    """Main test function."""
    
    print("🧪 KAFKA EVENT PRODUCTION TEST")
    print("=" * 60)
    
    # Step 1: Check initial state
    initial_produced = check_initial_metrics()
    
    # Step 2: Verify customer exists
    customer_exists = check_customer_exists()
    
    if not customer_exists:
        print("\n❌ Cannot proceed - customer cust_042 doesn't exist")
        return
    
    # Step 3: Check actual Kafka topic counts
    test_kafka_topic_counts()
    
    # Step 4: File test ticket
    ticket_success = file_test_ticket()
    
    if not ticket_success:
        print("\n❌ Cannot proceed - ticket filing failed")
        return
    
    # Step 5: Check if metrics increased
    kafka_success = check_metrics_after(initial_produced)
    
    # Step 6: Final diagnosis
    print("\n🔍 DIAGNOSIS")
    print("=" * 50)
    
    if kafka_success:
        print("✅ WORKING: Tickets are producing Kafka events")
        print("📋 Your Flink SQL job should process these events")
        print("⏰ Wait up to 5 minutes for automatic Flink summary")
    else:
        print("❌ ISSUE: Tickets filed but no Kafka events produced")
        print("🔧 Possible causes:")
        print("   • Async database not connected to Kafka producer")
        print("   • Kafka producer failing silently")
        print("   • Customer lookup failing (no customer data for event)")
        print("   • Event production happening but metrics not updating")

if __name__ == "__main__":
    main()