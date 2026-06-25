#!/usr/bin/env python3
"""
Test script to check what data is actually being produced to support.tickets topic.
This will help identify the schema mismatch causing Flink deserialization errors.
"""

import asyncio
import requests
import json
from datetime import datetime

BASE_URL = "http://localhost:8000"

def test_ticket_production():
    """File a ticket and check the Kafka metrics."""
    
    print("🧪 TESTING TICKET PRODUCTION & SCHEMA")
    print("=" * 50)
    
    # Check initial metrics
    response = requests.get(f"{BASE_URL}/api/debug/kafka-status")
    initial_metrics = response.json()
    initial_produced = initial_metrics.get("metrics", {}).get("topics", {}).get("support.tickets", {}).get("produced", 0)
    
    print(f"📊 Initial support.tickets produced: {initial_produced}")
    
    # File a test ticket
    ticket_data = {
        "subject": f"Schema test ticket - {datetime.now().strftime('%H:%M:%S')}",
        "message": "Testing schema compliance",
        "severity": "medium"
    }
    
    print(f"\n📋 Filing ticket: {ticket_data['subject']}")
    
    response = requests.post(f"{BASE_URL}/api/customer/cust_042/ticket", json=ticket_data)
    result = response.json()
    
    print(f"📊 Server response: {result}")
    
    # Wait for async processing
    import time
    time.sleep(3)
    
    # Check metrics after
    response = requests.get(f"{BASE_URL}/api/debug/kafka-status")
    final_metrics = response.json()
    final_produced = final_metrics.get("metrics", {}).get("topics", {}).get("support.tickets", {}).get("produced", 0)
    
    print(f"\n📈 Final support.tickets produced: {final_produced}")
    print(f"📈 Difference: +{final_produced - initial_produced}")
    
    if final_produced > initial_produced:
        print("✅ Event was produced to Kafka")
        
        # Now let's check what the actual event looks like
        print("\n🔍 EXPECTED SCHEMA FIELDS:")
        expected_fields = [
            "customer_id", "name", "email", "company", "plan", "mrr",
            "event_type", "ticket_id", "subject", "severity", "timestamp"
        ]
        for field in expected_fields:
            print(f"   • {field}")
            
        print("\n⚠️  SCHEMA MISMATCH DIAGNOSIS:")
        print("   The Flink deserialization error suggests the actual event")
        print("   is missing some required fields or has extra fields.")
        print("   Common issues:")
        print("   • Missing 'email', 'company', 'plan', 'mrr' fields")
        print("   • Wrong field names or types") 
        print("   • Missing 'name' field (should come from customer lookup)")
        
        return True
    else:
        print("❌ No event was produced to Kafka")
        return False

def check_schema_registry():
    """Check schema registry status."""
    
    print("\n📋 CHECKING SCHEMA REGISTRY")
    print("=" * 50)
    
    try:
        response = requests.get(f"{BASE_URL}/api/schema-registry")
        schema_info = response.json()
        
        print(f"📡 Schema Registry URL: {schema_info.get('config', {}).get('url', 'N/A')}")
        print(f"📊 Schemas registered: {schema_info.get('config', {}).get('schemas_registered', 0)}")
        
        # Check support.tickets schema
        support_schema = schema_info.get('schemas', {}).get('support.tickets', {})
        if support_schema:
            required_fields = support_schema.get('required', [])
            properties = list(support_schema.get('properties', {}).keys())
            
            print(f"\n📋 support.tickets schema:")
            print(f"   Required fields: {required_fields}")
            print(f"   All properties: {properties}")
        else:
            print("❌ No support.tickets schema found")
            
    except Exception as e:
        print(f"❌ Error checking schema registry: {e}")

def main():
    """Main test function."""
    
    print("🚨 FLINK DESERIALIZATION ERROR DEBUG")
    print("=" * 60)
    
    # Test ticket production
    success = test_ticket_production()
    
    # Check schema registry
    check_schema_registry()
    
    print("\n🔧 SUGGESTED FIXES:")
    if success:
        print("✅ Events are being produced, but schema mismatch in Flink")
        print("   1. Check if all required fields are included in the event")
        print("   2. Verify field types match the schema")
        print("   3. Ensure 'name' field is populated from customer lookup")
        print("   4. Check if 'email', 'company', 'plan', 'mrr' are included")
    else:
        print("❌ No events produced - fix Kafka production first")
    
    print("\n📋 NEXT STEPS:")
    print("   1. Examine server logs for Kafka production details")
    print("   2. Check async database customer lookup")
    print("   3. Verify all schema fields are populated")
    print("   4. Test with simplified schema if needed")

if __name__ == "__main__":
    main()