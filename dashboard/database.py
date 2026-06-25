import sqlite3
from pathlib import Path

DB_PATH = Path(__file__).parent.parent / "data" / "revenueos.db"


def get_db():
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(DB_PATH))
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    conn = get_db()
    c = conn.cursor()

    # Drop and recreate for fresh demo every time
    c.executescript("""
    DROP TABLE IF EXISTS orders;
    DROP TABLE IF EXISTS tickets;
    DROP TABLE IF EXISTS ticket_responses;
    DROP TABLE IF EXISTS payments;
    DROP TABLE IF EXISTS subscriptions;
    DROP TABLE IF EXISTS products;
    DROP TABLE IF EXISTS customers;
    DROP TABLE IF EXISTS employees;
    DROP TABLE IF EXISTS admins;
    DROP TABLE IF EXISTS customer_churn_prompts;

    CREATE TABLE customers (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        email TEXT UNIQUE NOT NULL,
        password TEXT NOT NULL,
        company TEXT,
        plan TEXT DEFAULT 'Starter',
        mrr REAL DEFAULT 0,
        balance REAL DEFAULT 5000.00,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );

    CREATE TABLE customer_churn_prompts (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        customer_id TEXT NOT NULL,
        customer_name TEXT NOT NULL,
        plan TEXT NOT NULL,
        mrr REAL NOT NULL,
        event_context TEXT NOT NULL,
        severity TEXT DEFAULT 'medium',
        amount_at_risk REAL DEFAULT 0,
        processed BOOLEAN DEFAULT 0,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        FOREIGN KEY (customer_id) REFERENCES customers(id)
    );

    CREATE TABLE products (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL,
        price REAL NOT NULL,
        description TEXT,
        category TEXT,
        image TEXT DEFAULT '📦',
        stock INTEGER DEFAULT 100
    );

    CREATE TABLE orders (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        customer_id TEXT NOT NULL,
        product_id INTEGER,
        amount REAL NOT NULL,
        status TEXT DEFAULT 'completed',
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        FOREIGN KEY (customer_id) REFERENCES customers(id),
        FOREIGN KEY (product_id) REFERENCES products(id)
    );

    CREATE TABLE tickets (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        customer_id TEXT NOT NULL,
        ticket_id TEXT,
        subject TEXT NOT NULL,
        message TEXT,
        severity TEXT DEFAULT 'medium',
        status TEXT DEFAULT 'open',
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        FOREIGN KEY (customer_id) REFERENCES customers(id)
    );

    CREATE TABLE ticket_responses (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ticket_id TEXT NOT NULL,
        customer_id TEXT NOT NULL,
        answer TEXT NOT NULL,
        intent TEXT,
        confidence REAL,
        source_document TEXT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );

    CREATE TABLE payments (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        customer_id TEXT NOT NULL,
        amount REAL NOT NULL,
        status TEXT DEFAULT 'success',
        method TEXT DEFAULT 'card',
        card_last4 TEXT DEFAULT '4242',
        failure_reason TEXT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        FOREIGN KEY (customer_id) REFERENCES customers(id)
    );

    CREATE TABLE subscriptions (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        customer_id TEXT NOT NULL,
        plan TEXT NOT NULL,
        price REAL NOT NULL,
        status TEXT DEFAULT 'active',
        next_billing TIMESTAMP,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        FOREIGN KEY (customer_id) REFERENCES customers(id)
    );

    CREATE TABLE employees (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        email TEXT UNIQUE NOT NULL,
        password TEXT NOT NULL,
        role TEXT DEFAULT 'Account Manager',
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );

    CREATE TABLE admins (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        email TEXT UNIQUE NOT NULL,
        password TEXT NOT NULL,
        role TEXT DEFAULT 'Admin',
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """)

    # Seed employees
    c.executemany("INSERT INTO employees (id, name, email, password, role) VALUES (?,?,?,?,?)", [
        ("emp_001", "James Wilson", "james@revenueos.io", "demo123", "Account Manager"),
        ("emp_002", "Anna Roberts", "anna@revenueos.io", "demo123", "Customer Success"),
    ])

    # Seed admins
    c.executemany("INSERT INTO admins (id, name, email, password, role) VALUES (?,?,?,?,?)", [
        ("admin_001", "David Park", "admin@revenueos.io", "demo123", "System Admin"),
    ])

    # Seed customers (assigned_employee links to employee)
    c.executemany("INSERT INTO customers (id, name, email, password, company, plan, mrr, balance) VALUES (?,?,?,?,?,?,?,?)", [
        ("cust_042", "Sarah Chen", "vinodkumar.senrayar@gmail.com", "demo123", "TechCorp Inc", "Enterprise", 1033, 5000),
        ("cust_043", "Mike Torres", "mike@techcorp.io", "demo123", "TechCorp Inc", "Enterprise", 499, 3000),
        ("cust_044", "Lisa Park", "lisa@startup.co", "demo123", "StartupCo", "Growth", 299, 2000),
    ])

    # Seed products (some in stock, some out of stock)
    c.executemany("INSERT INTO products (name, price, description, category, image, stock) VALUES (?,?,?,?,?,?)", [
        ("Enterprise Plan", 299.00, "Full platform access with unlimited users and priority support", "subscription", "🏢", 100),
        ("API Credits (10K)", 49.00, "10,000 API calls for your integrations and automations", "addon", "⚡", 50),
        ("Enterprise Add-on", 199.00, "Advanced analytics, custom dashboards, and AI insights", "addon", "📊", 0),  # OUT OF STOCK
        ("Priority Support", 99.00, "24/7 dedicated support channel with 1-hour response SLA", "addon", "🛡️", 25),
        ("Data Export Pack", 79.00, "Bulk data export, custom reports, and scheduled exports", "addon", "📁", 100),
        ("Team Seats (5)", 149.00, "Add 5 additional team members to your workspace", "addon", "👥", 0),  # OUT OF STOCK
        ("Webhook Pro", 59.00, "Unlimited webhooks with retry logic and detailed logs", "addon", "🔗", 30),
        ("Custom Domain", 129.00, "Use your own domain for customer-facing portals", "addon", "🌐", 15),
        ("AI Copilot", 199.00, "AI-powered assistant for your workflow automation", "premium", "🤖", 10),
    ])

    # Active subscription for Sarah
    c.execute("INSERT INTO subscriptions (customer_id, plan, price, status, next_billing) VALUES (?,?,?,?,?)",
              ("cust_042", "Enterprise", 299.00, "active", "2025-02-15"))

    # Some existing orders for Sarah
    c.executemany("INSERT INTO orders (customer_id, product_id, amount, status, created_at) VALUES (?,?,?,?,?)", [
        ("cust_042", 1, 299.00, "completed", "2025-01-15 10:30:00"),
        ("cust_042", 2, 49.00, "completed", "2025-01-18 14:20:00"),
        ("cust_042", 4, 99.00, "completed", "2025-01-20 09:15:00"),
    ])

    conn.commit()
    conn.close()
