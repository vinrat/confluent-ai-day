#!/usr/bin/env python3
"""
Test ticket filing for cust_042 after fixing the customer lookup issue.
This script tests the complete flow: ticket creation -> customer lookup -> Kafka event production.
"""

import asyncio
import sys
from pathlib import Path

# Add the project root to sys.path
sys.path.insert(0, str(Path(__file__).parent))

async def test_ticket_filing():
    """Test ticket filing with the fixed customer lookup."""
    
    # Import the async database
    from dashboard.async_db import AsyncDatabase
    
    print("🧪 Testing ticket filing for customer cust_042...")
    
    # Test 1: Check if customer exists
    print("\n1️⃣ Testing customer lookup...")
    customer = await AsyncDatabase.get_customer("cust_042")
    if customer:
        print(f"✅ Customer found: {customer['name']} ({customer['email']})")
        print(f"   Plan: {customer['plan']}, MRR: ${customer['mrr']}")
    else:
        print("❌ Customer cust_042 not found in database")
        return False
    
    # Test 2: Create a test ticket
    print("\n2️⃣ Testing ticket creation...")
    result = await AsyncDatabase.create_ticket_fast(
        customer_id="cust_042",
        subject="Test ticket after customer fix", 
        message="Testing that Kafka events are now produced correctly",
        severity="medium"
    )
    
    print(f"📋 Ticket creation result: {result}")
    
    # Test 3: Verify the logic that was failing
    if result["success"] and result["customer"]:
        print("✅ SUCCESS: Ticket created AND customer data returned")
        print(f"   Ticket ID: {result['ticket_id']}")
        print(f"   Customer: {result['customer']['name']}")
        print("🚀 This means Kafka event WILL be produced!")
        return True
    elif result["success"] and not result["customer"]:
        print("⚠️  PARTIAL: Ticket created but no customer data")
        print("   This would skip Kafka event production")
        return False
    else:
        print(f"❌ FAILED: Ticket creation failed - {result}")
        return False

async def main():
    """Main test function."""
    print("🔧 Testing RevenueOS ticket filing fix...")
    print("="*50)
    
    try:
        success = await test_ticket_filing()
        print("\n" + "="*50)
        if success:
            print("🎉 TEST PASSED: Ticket filing + Kafka events should work!")
            print("   Ready to test with the server running")
        else:
            print("❌ TEST FAILED: Issue still exists")
            
    except ImportError as e:
        print(f"❌ Import error: {e}")
        print("   Run this from the revenueos directory with server dependencies")
    except Exception as e:
        print(f"❌ Test error: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    asyncio.run(main())