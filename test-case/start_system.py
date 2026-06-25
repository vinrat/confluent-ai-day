#!/usr/bin/env python3
"""
RevenueOS Concurrent System Startup & Test Script
"""

import asyncio
import sys
from pathlib import Path

# Add project root to path
project_root = Path(__file__).parent
sys.path.insert(0, str(project_root))

async def quick_system_test():
    """Quick test to verify everything is working."""
    
    print("🧪 RevenueOS Concurrent System Test")
    print("=" * 40)
    
    tests_passed = 0
    total_tests = 0
    
    # Test 1: Import async database
    try:
        print("1. Testing async database import...")
        from dashboard.async_db import AsyncDatabase, db_pool
        db_pool.ensure_initialized()
        print("   ✅ Async database initialized")
        tests_passed += 1
    except Exception as e:
        print(f"   ❌ Database error: {e}")
    total_tests += 1
    
    # Test 2: Import async agents
    try:
        print("2. Testing async agents import...")
        from agents.async_graph import AGENT_MANAGER
        active = AGENT_MANAGER.get_active_pipelines()
        print(f"   ✅ Agent manager ready ({len(active)} active pipelines)")
        tests_passed += 1
    except Exception as e:
        print(f"   ❌ Agents error: {e}")
    total_tests += 1
    
    # Test 3: Test async database operations
    try:
        print("3. Testing async database operations...")
        from dashboard.async_db import AsyncDatabase
        
        # Test customer lookup
        customer = await AsyncDatabase.get_customer("cust_001")
        if customer:
            print(f"   ✅ Customer lookup: {customer['name']}")
            tests_passed += 1
        else:
            print("   ❌ No customer found")
    except Exception as e:
        print(f"   ❌ DB operation error: {e}")
    total_tests += 1
    
    # Test 4: Test concurrent operations
    try:
        print("4. Testing concurrent database transactions...")
        from dashboard.async_db import AsyncDatabase
        
        # Create 3 concurrent tasks
        tasks = []
        for i in range(3):
            task = AsyncDatabase.create_ticket_fast(
                "cust_001",
                f"Test concurrent ticket {i+1}",
                f"This is concurrent test ticket {i+1}",
                "medium"
            )
            tasks.append(task)
        
        # Execute all concurrently
        results = await asyncio.gather(*tasks)
        successful = len([r for r in results if r.get("success")])
        print(f"   ✅ Concurrent transactions: {successful}/3 successful")
        tests_passed += 1
    except Exception as e:
        print(f"   ❌ Concurrency test error: {e}")
    total_tests += 1
    
    print("\n" + "=" * 40)
    print(f"Test Results: {tests_passed}/{total_tests} passed")
    
    if tests_passed == total_tests:
        print("🎉 All tests passed! System is ready for concurrent demo.")
        return True
    else:
        print("⚠️  Some tests failed. Check the implementation.")
        return False

def print_startup_instructions():
    """Print instructions for starting the server."""
    print("\n📋 Startup Instructions:")
    print("-" * 30)
    print("1. Start the server:")
    print("   python dashboard/server.py")
    print()
    print("2. Test concurrent functionality:")
    print("   python concurrent_demo.py")
    print()
    print("3. Access dashboards:")
    print("   http://localhost:8000/customer")
    print("   http://localhost:8000/employee") 
    print("   http://localhost:8000/admin")
    print()
    print("4. Run stress test:")
    print("   python concurrent_demo.py stress")

def main():
    """Main startup function."""
    print("🚀 RevenueOS Concurrent System")
    print("Starting system checks...")
    
    # Run async test
    success = asyncio.run(quick_system_test())
    
    # Print instructions
    print_startup_instructions()
    
    if success:
        print("\n✅ System ready! You can now start the server.")
        return 0
    else:
        print("\n❌ System not ready. Fix errors before starting.")
        return 1

if __name__ == "__main__":
    sys.exit(main())