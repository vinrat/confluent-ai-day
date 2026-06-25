import json
import time
from datetime import datetime, timedelta
from confluent_kafka import Producer
import sys
sys.path.append("..")
from config.settings import get_kafka_config, TOPICS


def get_churn_scenario():
    """Simulates a customer going through churn signals over time."""
    now = datetime.utcnow()
    customer = {
        "customer_id": "cust_042",
        "name": "Sarah Chen",
        "email": "vinodkumar.senrayar@gmail.com",
        "company": "TechCorp Inc",
        "plan": "Enterprise",
        "mrr": 1033,
    }

    events = [
        {
            "topic": TOPICS["support"],
            "event": {
                **customer,
                "event_type": "support_ticket",
                "ticket_id": "TKT-4521",
                "subject": "Order #8834 never arrived",
                "severity": "high",
                "timestamp": (now - timedelta(hours=2)).isoformat(),
            },
        },
        {
            "topic": TOPICS["support"],
            "event": {
                **customer,
                "event_type": "support_ticket",
                "ticket_id": "TKT-4525",
                "subject": "Requesting full refund",
                "severity": "high",
                "timestamp": (now - timedelta(hours=1)).isoformat(),
            },
        },
        {
            "topic": TOPICS["payments"],
            "event": {
                **customer,
                "event_type": "payment_failed",
                "amount": 299.00,
                "currency": "USD",
                "reason": "card_declined",
                "retry_count": 2,
                "timestamp": (now - timedelta(minutes=30)).isoformat(),
            },
        },
        {
            "topic": TOPICS["email"],
            "event": {
                **customer,
                "event_type": "email_unsubscribe",
                "campaign": "weekly_product_updates",
                "timestamp": (now - timedelta(minutes=15)).isoformat(),
            },
        },
        {
            "topic": TOPICS["orders"],
            "event": {
                **customer,
                "event_type": "cart_abandoned",
                "cart_value": 450.00,
                "items": ["Enterprise Add-on", "API Credits"],
                "timestamp": (now - timedelta(minutes=5)).isoformat(),
            },
        },
    ]
    return events


def produce_events(events):
    """Produces events to Kafka topics one by one."""
    config = get_kafka_config()
    producer = Producer(config)
    produced = []

    for item in events:
        topic = item["topic"]
        event = item["event"]
        key = event["customer_id"]
        value = json.dumps(event)

        producer.produce(topic, key=key, value=value)
        producer.flush()
        produced.append(event)
        print(f"✅ Produced to {topic}: {event['event_type']} | {event.get('subject', event.get('reason', event.get('campaign', '')))}")
        time.sleep(0.5)

    return produced


if __name__ == "__main__":
    print("🔴 Simulating Customer Churn Scenario...")
    print("=" * 50)
    events = get_churn_scenario()
    produce_events(events)
    print("=" * 50)
    print(f"✅ {len(events)} events produced to Kafka")
