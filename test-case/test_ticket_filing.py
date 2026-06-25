#!/usr/bin/env python3
"""
Test the complete ticket filing process to see where it breaks
"""

import sqlite3
import asyncio
import sys
import os
from pathlib import Path
from datetime import datetime, timezone

# Add parent directory to path
sys.path.insert(0, str(Path(__file__).parent))

from dashboard.async_db import AsyncDatabase

async def test_ticket_filing():
    """Test the complete ticket filing process"""
    
    print("🎫 Testing Complete Ticket Filing Process")
    print("=" * 50)
    
    # Test data
    customer_id = "cust_042"
    subject = "Test ticket for Flink debugging" 
    message = "This is a test ticket to verify the filing process works end-to-end"
    severity = "high"
    
    print(f"📝 Filing test ticket:")
    print(f"   Customer: {customer_id}")
    print(f"   Subject: {subject}")
    print(f"   Severity: {severity}")
    
    try:
        # Use the same async database call that the API uses
        result = await AsyncDatabase.create_ticket_fast(customer_id, subject, message, severity)
        
        print(f"\n📋 Ticket creation result:")
        print(f"   Success: {result.get('success')}")
        print(f"   Message: {result.get('message')}")
        print(f"   Customer found: {result.get('customer') is not None}")
        print(f"   Ticket ID: {result.get('ticket_id')}")
        
        if result["success"]:
            # Check if it's now in the database
            conn = sqlite3.connect("revenueos.db")
            conn.row_factory = sqlite3.Row
            
            # Get the newly created ticket
            new_ticket = conn.execute(
                "SELECT * FROM tickets WHERE id = ? ORDER BY created_at DESC", 
                (result["ticket_id"],)
            ).fetchone()
            
            if new_ticket:
                print(f"\n✅ Ticket successfully saved to database:")
                print(f"   ID: {new_ticket['id']}")
                print(f"   Subject: {new_ticket['subject']}")
                print(f"   Created: {new_ticket['created_at']}")
                print(f"   Customer ID: {new_ticket['customer_id']}")
                
                # Now test the manual trigger logic
                from datetime import timedelta
                five_minutes_ago = datetime.now(timezone.utc) - timedelta(minutes=5)
                
                recent_tickets = conn.execute("""
                    SELECT t.subject, t.created_at, t.severity, c.name as customer_name 
                    FROM tickets t 
                    JOIN customers c ON t.customer_id = c.id 
                    WHERE t.created_at >= ? 
                    ORDER BY t.created_at DESC
                """, (five_minutes_ago.strftime("%Y-%m-%d %H:%M:%S"),)).fetchall()
                
                print(f"\n🔍 Manual trigger would find: {len(recent_tickets)} tickets")
                for ticket in recent_tickets:
                    print(f"   - {ticket['subject']} ({ticket['created_at']})")
                    
            else:
                print(f"❌ Ticket not found in database after creation")
                
            conn.close()
        
    except Exception as e:
        print(f"❌ Error during ticket creation: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    asyncio.run(test_ticket_filing())