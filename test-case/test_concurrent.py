#!/usr/bin/env python3
"""
Quick test to verify concurrent request handling works.
"""

import asyncio
import time
import json
from pathlib import Path
import sys

# Add the project root to Python path
project_root = Path(__file__).parent
sys.path.insert(0, str(project_root))

async def test_async_database():
    """Test async database operations."""
    print("🔬 Testing async database operations...")
    
    try:
        from dashboard.async_db import AsyncDatabase
        
        # Test customer lookup
        customer = await AsyncDatabase.get_customer("cust_001")
        print(f"✅ Customer lookup: {customer['name'] if customer else 'Not found'}")
        
        # Test product lookup  
        product = await AsyncDatabase.get_product("prod_001")
        print(f"✅ Product lookup: {product['name'] if product else 'Not found'}")
        
        return True
    except Exception as e:
        print(f"❌ Database test failed: {e}")
        return False

async def test_concurrent_transactions():
    """Test multiple concurrent database transactions.""" 
    print("🔬 Testing concurrent database transactions...")
    
    try:
        from dashboard.async_db import AsyncDatabase
        
        # Simulate 5 concurrent customers filing tickets
        tasks = []
        for i in range(5):
            task = AsyncDatabase.create_ticket_fast(
                f"cust_00{i % 3 + 1}",  # Use existing customers
                f"Test ticket {i+1}",
                f"This is test ticket {i+1} for concurrency testing",
                "medium"
            )
            tasks.append(task)
        
        start_time = time.time()
        results = await asyncio.gather(*tasks)
        duration = time.time() - start_time
        
        successful = len([r for r in results if r.get("success")])
        print(f"✅ Concurrent tickets: {successful}/5 successful in {duration:.3f}s")
        
        return successful == 5
    except Exception as e:
        print(f"❌ Concurrent test failed: {e}")
        return False

async def test_agent_manager():
    """Test the async agent manager.""" 
    print("🔬 Testing agent manager...")
    
    try:
        from agents.async_graph import AGENT_MANAGER
        
        # Check that manager is initialized
        active_pipelines = AGENT_MANAGER.get_active_pipelines()
        print(f"✅ Agent manager initialized, active pipelines: {len(active_pipelines)}")
        
        return True
    except Exception as e:
        print(f"❌ Agent manager test failed: {e}")
        return False

async def run_all_tests():
    """Run all tests."""
    print("🧪 RevenueOS Concurrent Functionality Tests")
    print("=" * 50)
    
    tests = [
        ("Async Database", test_async_database),
        ("Concurrent Transactions", test_concurrent_transactions),
        ("Agent Manager", test_agent_manager),
    ]
    
    results = []
    for test_name, test_func in tests:
        print(f"\n🔍 Running {test_name} test...")
        try:
            result = await test_func()
            results.append(result)
            status = "✅ PASSED" if result else "❌ FAILED"
            print(f"{status}: {test_name}")
        except Exception as e:
            print(f"❌ FAILED: {test_name} - {e}")
            results.append(False)
    
    print("\n📊 Test Summary:")
    passed = sum(results)
    total = len(results)
    print(f"Passed: {passed}/{total}")
    
    if passed == total:
        print("🎉 All tests passed! System ready for concurrent demo.")
    else:
        print("⚠️  Some tests failed. Check the implementation.")
    
    return passed == total

if __name__ == "__main__":
    success = asyncio.run(run_all_tests())
    sys.exit(0 if success else 1)