#!/usr/bin/env python3
"""
Test the exact database connection and query used by the server.
"""

import sys
from pathlib import Path
from datetime import datetime, timedelta, timezone

# Add the project root to sys.path
sys.path.insert(0, str(Path(__file__).parent))

def test_server_database_connection():
    """Test using the same database connection as the server."""
    
    print("🔍 TESTING SERVER DATABASE CONNECTION")
    print("=" * 50)
    
    try:
        # Import the same database function the server uses
        from dashboard.database import get_db
        
        conn = get_db()
        
        # Use the exact same query and logic as the manual trigger
        five_minutes_ago = datetime.now(timezone.utc) - timedelta(minutes=5)
        
        print(f"🕐 Server time: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')} UTC")
        print(f"🕐 Searching from: {five_minutes_ago.strftime('%Y-%m-%d %H:%M:%S')} UTC")
        
        # Exact query from manual trigger
        tickets = conn.execute(
            "SELECT t.subject, t.created_at, t.severity, c.name as customer_name FROM tickets t JOIN customers c ON t.customer_id = c.id WHERE t.created_at >= ? ORDER BY t.created_at DESC",
            (five_minutes_ago.strftime("%Y-%m-%d %H:%M:%S"),)
        ).fetchall()
        
        print(f"\n📊 Server query results: {len(tickets)} tickets found")
        
        if tickets:
            for ticket in tickets:
                print(f"   ✅ {ticket['customer_name']}: {ticket['subject']}")
                print(f"      Created: {ticket['created_at']}")
                print(f"      Severity: {ticket['severity']}")
        else:
            print("   ❌ No tickets found by server query")
            
            # Let's check what tickets exist with different time windows
            print("\n🔍 Checking different time windows:")
            
            # Last hour
            one_hour_ago = datetime.now(timezone.utc) - timedelta(hours=1)
            hour_tickets = conn.execute(
                "SELECT COUNT(*) FROM tickets t JOIN customers c ON t.customer_id = c.id WHERE t.created_at >= ?",
                (one_hour_ago.strftime("%Y-%m-%d %H:%M:%S"),)
            ).fetchone()[0]
            print(f"   Last hour: {hour_tickets} tickets")
            
            # Last day
            one_day_ago = datetime.now(timezone.utc) - timedelta(days=1)
            day_tickets = conn.execute(
                "SELECT COUNT(*) FROM tickets t JOIN customers c ON t.customer_id = c.id WHERE t.created_at >= ?",
                (one_day_ago.strftime("%Y-%m-%d %H:%M:%S"),)
            ).fetchone()[0]
            print(f"   Last day: {day_tickets} tickets")
            
            # Check raw ticket timestamps
            print("\n📅 Raw ticket timestamps:")
            all_tickets = conn.execute(
                "SELECT subject, created_at, datetime(created_at) as parsed_time FROM tickets ORDER BY created_at DESC LIMIT 5"
            ).fetchall()
            
            for ticket in all_tickets:
                print(f"   📋 {ticket['subject']}")
                print(f"      Raw: {ticket['created_at']}")
                print(f"      Parsed: {ticket['parsed_time']}")
        
        conn.close()
        return len(tickets) > 0
        
    except Exception as e:
        print(f"❌ Server database test failed: {e}")
        import traceback
        traceback.print_exc()
        return False

def main():
    """Main test function."""
    
    print("🧪 SERVER DATABASE CONNECTION TEST")
    print("=" * 60)
    
    success = test_server_database_connection()
    
    if success:
        print("\n✅ SERVER DATABASE: Found tickets - manual trigger should work")
        print("🔧 If manual trigger still fails, there may be a server caching issue")
    else:
        print("\n❌ SERVER DATABASE: No tickets found")
        print("🔧 This explains why manual trigger fails")
        print("💡 Possible issues:")
        print("   • Server using different database file")
        print("   • Timezone mismatch between debug and server")
        print("   • Database connection issue in server")

if __name__ == "__main__":
    main()