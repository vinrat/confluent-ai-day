import networkx as nx
from datetime import datetime


# Singleton graph instance — persists across the application lifecycle
_graph_instance = None


def get_graph():
    """Returns the singleton knowledge graph, seeding baseline data on first call."""
    global _graph_instance
    if _graph_instance is None:
        _graph_instance = _seed_baseline_graph()
    return _graph_instance


def _seed_baseline_graph():
    """Seeds the graph with baseline CRM/product data (simulates initial DB sync).
    In production this would be populated from a Kafka connector reading from CRM/DB."""
    G = nx.DiGraph()

    # Baseline customer profile (from CRM sync)
    G.add_node("cust_042", type="customer", name="Sarah Chen", email="sarah.chen@techcorp.io",
               company="TechCorp Inc", plan="Enterprise", mrr=1033, ltv=12400,
               signup_date="2022-03-15", account_manager="James Wilson",
               avg_monthly_orders=8, nps_score=3, team_size=5)

    # Product catalog (static reference data)
    G.add_node("enterprise_plan", type="product", name="Enterprise Plan", price=299, billing="monthly")
    G.add_edge("cust_042", "enterprise_plan", relation="subscribed_to")

    # Org structure
    G.add_node("james_wilson", type="employee", name="James Wilson", role="Account Manager")
    G.add_edge("james_wilson", "cust_042", relation="manages")

    # Related accounts (same company)
    G.add_node("cust_043", type="customer", name="Mike Torres", company="TechCorp Inc", plan="Enterprise")
    G.add_node("cust_044", type="customer", name="Lisa Park", company="TechCorp Inc", plan="Enterprise")
    G.add_edge("cust_042", "cust_043", relation="same_company")
    G.add_edge("cust_042", "cust_044", relation="same_company")

    return G


def ingest_event(event: dict):
    """Dynamically updates the knowledge graph from a Kafka event.
    Called by the consumer each time an event is received from any topic."""
    G = get_graph()
    event_type = event.get("event_type")
    customer_id = event.get("customer_id")
    timestamp = event.get("timestamp", datetime.utcnow().isoformat())

    if not customer_id:
        return

    # Ensure customer node exists
    if customer_id not in G:
        G.add_node(customer_id, type="customer",
                   name=event.get("name", "Unknown"),
                   email=event.get("email", ""),
                   company=event.get("company", ""),
                   plan=event.get("plan", ""),
                   mrr=event.get("mrr", 0))

    if event_type == "support_ticket":
        ticket_id = event.get("ticket_id", f"TKT-{timestamp}")
        G.add_node(ticket_id, type="ticket",
                   subject=event.get("subject", ""),
                   severity=event.get("severity", "medium"),
                   status="open", created_at=timestamp)
        G.add_edge(customer_id, ticket_id, relation="opened")

    elif event_type == "payment_failed":
        pay_id = f"pay_fail_{timestamp}"
        G.add_node(pay_id, type="payment", status="failed",
                   amount=event.get("amount", 0),
                   reason=event.get("reason", "unknown"),
                   retry_count=event.get("retry_count", 0),
                   created_at=timestamp)
        G.add_edge(customer_id, pay_id, relation="payment_attempt")

    elif event_type in ("order", "cart_abandoned"):
        order_id = event.get("order_id", f"order_{timestamp}")
        G.add_node(order_id, type="order",
                   status="abandoned" if event_type == "cart_abandoned" else "placed",
                   value=event.get("cart_value", event.get("amount", 0)),
                   items=event.get("items", []),
                   created_at=timestamp)
        G.add_edge(customer_id, order_id, relation="placed")

    elif event_type == "email_unsubscribe":
        unsub_id = f"unsub_{timestamp}"
        G.add_node(unsub_id, type="email_event",
                   action="unsubscribe",
                   campaign=event.get("campaign", ""),
                   created_at=timestamp)
        G.add_edge(customer_id, unsub_id, relation="email_action")


def build_demo_graph():
    """Builds the graph with baseline + simulated Kafka events for demo.
    Calls ingest_event() to show dynamic population."""
    G = get_graph()

    # Demo events removed — graph now populated only from real Kafka events
    # In production, events flow from Kafka → ingest_event() → Knowledge Graph
    demo_events = []

    for event in demo_events:
        ingest_event(event)

    return G


def get_customer_context(G, customer_id):
    """Retrieves full context for a customer from the knowledge graph."""
    if customer_id not in G:
        return None

    customer = G.nodes[customer_id]
    context = {
        "customer": dict(customer),
        "orders": [],
        "tickets": [],
        "payments": [],
        "products": [],
        "related_customers": [],
        "account_manager": None,
    }

    for _, target, data in G.out_edges(customer_id, data=True):
        node = G.nodes[target]
        node_type = node.get("type")
        if node_type == "order":
            context["orders"].append(dict(node) | {"id": target})
        elif node_type == "ticket":
            context["tickets"].append(dict(node) | {"id": target})
        elif node_type == "payment":
            context["payments"].append(dict(node) | {"id": target})
        elif node_type == "product":
            context["products"].append(dict(node) | {"id": target})
        elif node_type == "customer":
            context["related_customers"].append(dict(node) | {"id": target})

    # Find account manager (incoming edge)
    for source, _, data in G.in_edges(customer_id, data=True):
        node = G.nodes[source]
        if node.get("type") == "employee":
            context["account_manager"] = dict(node) | {"id": source}

    return context


def format_context_for_llm(context):
    """Formats knowledge graph context into a string for the LLM."""
    c = context["customer"]
    lines = [
        f"## Customer Profile",
        f"- Name: {c['name']}",
        f"- Company: {c['company']}",
        f"- Plan: {c['plan']} (${c['mrr']}/mo)",
        f"- Lifetime Value: ${c['ltv']}/year",
        f"- Account Manager: {c.get('account_manager', 'Unknown')}",
        f"- Avg Monthly Orders: {c.get('avg_monthly_orders', 'N/A')}",
        f"- NPS Score: {c.get('nps_score', 'N/A')}/10",
        f"- Team Size: {c.get('team_size', 1)}",
        "",
        f"## Open Support Tickets ({len(context['tickets'])})",
    ]
    for t in context["tickets"]:
        lines.append(f"- [{t['severity'].upper()}] {t['subject']} (status: {t['status']})")

    lines.append(f"\n## Recent Orders ({len(context['orders'])})")
    for o in context["orders"]:
        date = o.get('date', o.get('created_at', 'N/A'))
        lines.append(f"- ${o['value']} - {o['status']} ({date})")

    lines.append(f"\n## Payment Issues ({len(context['payments'])})")
    for p in context["payments"]:
        lines.append(f"- ${p['amount']} - {p['status']} ({p['reason']})")

    lines.append(f"\n## Subscribed Products")
    for prod in context["products"]:
        lines.append(f"- {prod['name']} (${prod['price']}/mo)")

    if context["related_customers"]:
        lines.append(f"\n## Related Accounts (same company)")
        for rc in context["related_customers"]:
            lines.append(f"- {rc['name']} ({rc['plan']})")

    if context["account_manager"]:
        am = context["account_manager"]
        lines.append(f"\n## Account Manager: {am['name']} ({am['role']})")

    return "\n".join(lines)
