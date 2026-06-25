#!/usr/bin/env python3
"""
Manual database initialization and test script.
This will create the database and test if async operations work.
"""

import asyncio
import sys
from pathlib import Path

# Add the project root to sys.path
sys.path.insert(0, str(Path(__file__).parent))

async def test_async_database():
    """Test the async database creation and operations."""
    
    print("🔧 Testing Async Database Setup")
    print("=" * 40)
    
    try:
        from dashboard.async_db import AsyncDatabase, db_pool
        
        # Force database initialization
        print("1️⃣ Initializing database pool...")
        db_pool.ensure_initialized()
        print("✅ Database pool initialized")
        
        # Test customer lookup
        print("2️⃣ Testing customer lookup...")
        customer = await AsyncDatabase.get_customer("cust_042")
        if customer:
            print(f"✅ Customer found: {customer['name']} ({customer['email']})")
        else:
            print("❌ Customer cust_042 not found")
            return False
        
        # Test ticket creation
        print("3️⃣ Testing ticket creation...")
        result = await AsyncDatabase.create_ticket_fast(
            customer_id="cust_042",
            subject="Async DB test ticket",
            message="Testing async database functionality",
            severity="low"
        )
        
        if result["success"]:
            print(f"✅ Ticket created successfully: ID {result['ticket_id']}")
            if result["customer"]:
                print(f"   Customer data: {result['customer']['name']}")
            else:
                print("   ⚠️ Customer data missing in result")
        else:
            print(f"❌ Ticket creation failed: {result}")
            return False
        
        # Test ticket retrieval
        print("4️⃣ Testing ticket retrieval...")
        customer_again = await AsyncDatabase.get_customer("cust_042")
        if customer_again:
            print("✅ Customer lookup still works after ticket creation")
        
        # Check if database file exists now
        db_path = Path(__file__).parent / "revenueos.db"
        if db_path.exists():
            print(f"✅ Database file created: {db_path}")
            print(f"   File size: {db_path.stat().st_size} bytes")
        else:
            print("❌ Database file still not found")
        
        return True
        
    except Exception as e:
        print(f"❌ Async database test failed: {e}")
        import traceback
        traceback.print_exc()
        return False

async def test_manual_trigger():
    """Test manual trigger after ensuring database works."""
    
    import requests
    
    print("\n5️⃣ Testing manual trigger after database fix...")
    
    try:
        response = requests.post("http://localhost:8000/api/flink/trigger-summary")
        result = response.json()
        
        if result.get("success"):
            print("✅ Manual trigger now works!")
            print(f"   Tickets found: {result.get('ticket_count')}")
            print(f"   AI Summary: {result.get('summary')}")
        else:
            print(f"❌ Manual trigger still fails: {result.get('message')}")
            
    except Exception as e:
        print(f"❌ Error testing manual trigger: {e}")

async def main():
    """Main test function."""
    print("🧪 RevenueOS Database Diagnostic & Fix")
    print("=" * 50)
    
    success = await test_async_database()
    
    if success:
        print("\n🎉 Database setup successful!")
        await test_manual_trigger()
    else:
        print("\n❌ Database setup failed - check async_db.py configuration")

if __name__ == "__main__":
    asyncio.run(main())