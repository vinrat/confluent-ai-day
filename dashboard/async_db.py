import asyncio
import aiosqlite
import sqlite3
import threading
from datetime import datetime, timezone
from typing import Dict, List, Optional, Any
from contextlib import asynccontextmanager
import json
from pathlib import Path

_DB_PATH = str(Path(__file__).parent.parent / "data" / "revenueos.db")

# Connection pool for concurrent database operations
class AsyncDatabasePool:
    def __init__(self, db_path: str = _DB_PATH, max_connections: int = 50):
        self.db_path = db_path
        self.max_connections = max_connections
        self.semaphore = asyncio.Semaphore(max_connections)
        self._init_lock = threading.Lock()
        self._initialized = False
    
    def ensure_initialized(self):
        """Ensure database is initialized (thread-safe)."""
        if not self._initialized:
            with self._init_lock:
                if not self._initialized:
                    self._init_sync_db()
                    self._initialized = True
    
    def _init_sync_db(self):
        """Initialize database synchronously (called once)."""
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        
        # Create all tables
        conn.executescript("""
        CREATE TABLE IF NOT EXISTS customers (
            id TEXT PRIMARY KEY,
            name TEXT,
            email TEXT,
            password TEXT,
            company TEXT,
            plan TEXT,
            mrr REAL,
            balance REAL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        
        CREATE TABLE IF NOT EXISTS products (
            id TEXT PRIMARY KEY,
            name TEXT,
            price REAL,
            stock INTEGER,
            description TEXT
        );
        
        CREATE TABLE IF NOT EXISTS orders (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            customer_id TEXT,
            product_id TEXT,
            amount REAL,
            status TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        
        CREATE TABLE IF NOT EXISTS tickets (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            customer_id TEXT,
            subject TEXT,
            message TEXT,
            severity TEXT,
            status TEXT DEFAULT 'open',
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        
        CREATE TABLE IF NOT EXISTS payments (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            customer_id TEXT,
            amount REAL,
            status TEXT,
            failure_reason TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        
        CREATE TABLE IF NOT EXISTS subscriptions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            customer_id TEXT,
            plan TEXT,
            status TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        
        CREATE TABLE IF NOT EXISTS employees (
            id TEXT PRIMARY KEY,
            name TEXT,
            email TEXT,
            password TEXT,
            role TEXT
        );
        
        CREATE TABLE IF NOT EXISTS admins (
            id TEXT PRIMARY KEY,
            name TEXT,
            email TEXT,
            password TEXT,
            role TEXT
        );
        """)
        
        # Insert sample data if empty
        if conn.execute("SELECT COUNT(*) FROM customers").fetchone()[0] == 0:
            conn.executescript("""
            INSERT INTO customers (id, name, email, password, company, plan, mrr, balance) VALUES
            ('cust_001', 'Sarah Chen', 'sarah@acmecorp.com', 'demo123', 'Acme Corp', 'enterprise', 1033.0, 5000.0),
            ('cust_002', 'Mike Johnson', 'mike@startup.io', 'demo123', 'Startup Inc', 'pro', 299.0, 1000.0),
            ('cust_003', 'Lisa Wong', 'lisa@retailco.com', 'demo123', 'Retail Co', 'basic', 99.0, 500.0),
            ('cust_042', 'Alex Thompson', 'alex@techstartup.co', 'demo123', 'Tech Startup Co', 'pro', 599.0, 2500.0);
            
            INSERT INTO products (id, name, price, stock, description) VALUES
            ('prod_001', 'Enterprise Analytics', 1299.99, 100, 'Advanced analytics platform'),
            ('prod_002', 'Pro Dashboard', 599.99, 50, 'Professional dashboard suite'),
            ('prod_003', 'Basic Plan', 99.99, 200, 'Essential features');
            
            INSERT INTO employees (id, name, email, password, role) VALUES
            ('emp_001', 'James Wilson', 'james@revenueos.com', 'employee123', 'Account Manager'),
            ('emp_002', 'Amanda Rodriguez', 'amanda@revenueos.com', 'employee123', 'Customer Success');
            
            INSERT INTO admins (id, name, email, password, role) VALUES
            ('admin_001', 'Alex Thompson', 'alex@revenueos.com', 'admin123', 'System Admin');
            
            INSERT INTO subscriptions (customer_id, plan, status) VALUES
            ('cust_001', 'enterprise', 'active'),
            ('cust_002', 'pro', 'active'),
            ('cust_003', 'basic', 'active'),
            ('cust_042', 'pro', 'active');
            """)
        
        conn.commit()
        conn.close()
    
    @asynccontextmanager
    async def get_connection(self):
        """Get async database connection with concurrency control."""
        self.ensure_initialized()
        async with self.semaphore:
            async with aiosqlite.connect(self.db_path) as conn:
                conn.row_factory = aiosqlite.Row
                yield conn

# Global database pool
db_pool = AsyncDatabasePool(max_connections=100)

# Async database operations
class AsyncDatabase:
    @staticmethod
    async def get_customer(customer_id: str) -> Optional[Dict[str, Any]]:
        """Get customer by ID."""
        async with db_pool.get_connection() as conn:
            cursor = await conn.execute(
                "SELECT * FROM customers WHERE id = ?", (customer_id,)
            )
            row = await cursor.fetchone()
            return dict(row) if row else None
    
    @staticmethod
    async def get_customer_by_email(email: str, password: str) -> Optional[Dict[str, Any]]:
        """Authenticate customer."""
        async with db_pool.get_connection() as conn:
            cursor = await conn.execute(
                "SELECT * FROM customers WHERE email = ? AND password = ?", (email, password)
            )
            row = await cursor.fetchone()
            return dict(row) if row else None
    
    @staticmethod
    async def get_product(product_id: str) -> Optional[Dict[str, Any]]:
        """Get product by ID."""
        async with db_pool.get_connection() as conn:
            cursor = await conn.execute(
                "SELECT * FROM products WHERE id = ?", (product_id,)
            )
            row = await cursor.fetchone()
            return dict(row) if row else None
    
    @staticmethod
    async def create_purchase_transaction(customer_id: str, product_id: str, amount: float, simulate_failure: bool = False) -> Dict[str, Any]:
        """Handle complete purchase transaction atomically."""
        customer = await AsyncDatabase.get_customer(customer_id)
        product = await AsyncDatabase.get_product(product_id)
        
        if not customer or not product:
            return {"success": False, "error": "Customer or product not found"}
        
        if simulate_failure or customer["balance"] < product["price"]:
            # Create failed payment record
            async with db_pool.get_connection() as conn:
                await conn.execute(
                    "INSERT INTO payments (customer_id, amount, status, failure_reason) VALUES (?, ?, ?, ?)",
                    (customer_id, product["price"], "failed", "card_declined")
                )
                await conn.commit()
            return {"success": False, "error": "Payment declined", "reason": "card_declined", "customer": customer, "product": product}
        
        # Success transaction - all operations atomically
        new_balance = customer["balance"] - product["price"]
        
        async with db_pool.get_connection() as conn:
            await conn.execute("BEGIN")
            try:
                await conn.execute(
                    "UPDATE customers SET balance = ? WHERE id = ?", (new_balance, customer_id)
                )
                await conn.execute(
                    "UPDATE products SET stock = stock - 1 WHERE id = ?", (product_id,)
                )
                await conn.execute(
                    "INSERT INTO orders (customer_id, product_id, amount, status) VALUES (?, ?, ?, ?)",
                    (customer_id, product_id, product["price"], "completed")
                )
                await conn.execute(
                    "INSERT INTO payments (customer_id, amount, status) VALUES (?, ?, ?)",
                    (customer_id, product["price"], "success")
                )
                await conn.commit()
                
                return {
                    "success": True, 
                    "balance": new_balance, 
                    "message": f"Purchased {product['name']}",
                    "customer": customer,
                    "product": product
                }
            except Exception as e:
                await conn.rollback()
                return {"success": False, "error": str(e)}
    
    @staticmethod
    async def create_ticket_fast(customer_id: str, subject: str, message: str, severity: str = "medium") -> Dict[str, Any]:
        """Create ticket with customer data returned."""
        async with db_pool.get_connection() as conn:
            # Get customer and create ticket in parallel
            customer_task = conn.execute("SELECT * FROM customers WHERE id = ?", (customer_id,))
            ticket_task = conn.execute(
                "INSERT INTO tickets (customer_id, subject, message, severity) VALUES (?, ?, ?, ?)",
                (customer_id, subject, message, severity)
            )
            
            customer_cursor, ticket_cursor = await asyncio.gather(customer_task, ticket_task)
            await conn.commit()
            
            customer_row = await customer_cursor.fetchone()
            customer = dict(customer_row) if customer_row else None
            
            return {
                "success": True, 
                "message": "Ticket submitted",
                "customer": customer,
                "ticket_id": ticket_cursor.lastrowid
            }

# Async Kafka producer with connection pooling
class AsyncKafkaProducer:
    _producers = {}
    _lock = threading.Lock()
    
    @classmethod
    async def produce_event(cls, topic: str, key: str, value: dict, headers: list = None):
        """Produce to Kafka with connection reuse."""
        import threading
        from config.settings import get_kafka_config
        from confluent_kafka import Producer
        
        thread_id = threading.get_ident()
        
        # Get or create producer for this thread
        if thread_id not in cls._producers:
            with cls._lock:
                if thread_id not in cls._producers:
                    cls._producers[thread_id] = Producer(get_kafka_config())
        
        producer = cls._producers[thread_id]
        
        loop = asyncio.get_event_loop()
        
        def _sync_produce():
            print(f"🚀 Producing to Kafka: topic={topic}, key={key}, event_type={value.get('event_type', 'unknown')}")
            producer.produce(
                topic=topic,
                key=key,
                value=json.dumps(value),
                headers=headers or []
            )
            producer.flush()
            print(f"✅ Successfully produced to {topic}")
            
            # Update global kafka_metrics in main thread via asyncio
            import sys
            sys.path.insert(0, '/Users/vinodkumarsenrayar/Desktop/confluent/revenueos')
            try:
                from dashboard.server import kafka_metrics
                # Note: metrics are updated in the calling function now
            except:
                pass  # Metrics updated in main thread
        
        await loop.run_in_executor(None, _sync_produce)