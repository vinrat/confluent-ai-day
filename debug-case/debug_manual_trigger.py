#!/usr/bin/env python3
"""
Debug why manual trigger isn't finding the ticket that was published to Kafka
"""

import sqlite3
from datetime import datetime, timedelta, timezone
import json

def debug_manual_trigger():
    """Debug the manual trigger logic to see what's happening"""
    
    print("🔍 Debugging Manual Trigger - Why No Summary Found")
    print("=" * 60)
    
    # Connect to database
    db_path = "revenueos.db"  # Default path
    
    try:
        conn = sqlite3.connect(db_path)
        conn.row_factory = sqlite3.Row
        
        # Check total tickets in database
        total_tickets = conn.execute("SELECT COUNT(*) FROM tickets").fetchone()[0]
        print(f"📊 Total tickets in database: {total_tickets}")
        
        # Check recent tickets (what manual trigger looks for)
        five_minutes_ago = datetime.now(timezone.utc) - timedelta(minutes=5)
        print(f"⏰ Looking for tickets after: {five_minutes_ago.strftime('%Y-%m-%d %H:%M:%S')}")
        
        # This is the exact query the manual trigger uses
        recent_tickets_query = """
            SELECT t.subject, t.created_at, t.severity, c.name as customer_name 
            FROM tickets t 
            JOIN customers c ON t.customer_id = c.id 
            WHERE t.created_at >= ? 
            ORDER BY t.created_at DESC
        """
        
        recent_tickets = conn.execute(
            recent_tickets_query,
            (five_minutes_ago.strftime("%Y-%m-%d %H:%M:%S"),)
        ).fetchall()
        
        print(f"🎫 Recent tickets found by manual trigger: {len(recent_tickets)}")
        
        if len(recent_tickets) == 0:
            print("\n❌ NO RECENT TICKETS FOUND!")
            print("🔍 Let's check what tickets exist...")
            
            # Check all tickets with timestamps
            all_tickets = conn.execute("""
                SELECT t.id, t.subject, t.created_at, t.severity, t.customer_id, c.name as customer_name 
                FROM tickets t 
                LEFT JOIN customers c ON t.customer_id = c.id 
                ORDER BY t.created_at DESC 
                LIMIT 5
            """).fetchall()
            
            print(f"\n📋 Last 5 tickets in database:")
            for i, ticket in enumerate(all_tickets, 1):
                print(f"   {i}. Subject: {ticket['subject'][:40]}...")
                print(f"      Created: {ticket['created_at']}")
                print(f"      Customer ID: {ticket['customer_id']}")
                print(f"      Customer Name: {ticket['customer_name']}")
                print(f"      Severity: {ticket['severity']}")
                print()
                
            # Check if customer exists
            print("👥 Customer lookup for cust_042:")
            customer = conn.execute("SELECT * FROM customers WHERE id = 'cust_042'").fetchone()
            if customer:
                print(f"   ✅ Customer found: {customer['name']} ({customer['email']})")
            else:
                print(f"   ❌ Customer 'cust_042' not found in database!")
                
                # Show available customers
                customers = conn.execute("SELECT id, name, email FROM customers").fetchall()
                print(f"\n   Available customers:")
                for c in customers:
                    print(f"      {c['id']}: {c['name']} ({c['email']})")
        else:
            print(f"\n✅ Found {len(recent_tickets)} recent tickets:")
            for i, ticket in enumerate(recent_tickets, 1):
                print(f"   {i}. {ticket['customer_name']}: {ticket['subject']}")
                print(f"      Created: {ticket['created_at']}")
                print(f"      Severity: {ticket['severity']}")
                print()
                
        # Check timestamp format comparison
        print("\n🕐 Timestamp Analysis:")
        print(f"   Current UTC time: {datetime.now(timezone.utc)}")
        print(f"   Kafka message time: 2026-06-19T12:50:49.582605+00:00")
        print(f"   5 minutes ago cutoff: {five_minutes_ago}")
        
        # Parse the Kafka timestamp
        kafka_time = datetime.fromisoformat("2026-06-19T12:50:49.582605+00:00")
        print(f"   Kafka time parsed: {kafka_time}")
        print(f"   Is Kafka time > cutoff? {kafka_time > five_minutes_ago}")
        
        conn.close()
        
    except Exception as e:
        print(f"❌ Database error: {e}")
        
    # Check if the manual trigger API works with a longer time window
    print(f"\n💡 Try this:")
    print(f"   1. Click '📋 Summary' button in dashboard")
    print(f"   2. Or call: POST /api/flink/trigger-summary-flexible")
    print(f"      with body: {{'minutes_ago': 30}} for wider search")

if __name__ == "__main__":
    debug_manual_trigger()