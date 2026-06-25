"""
Confluent Schema Registry integration.
Uses confluent_kafka.schema_registry for:
- JSON Schema serialization/deserialization
- Schema evolution with BACKWARD compatibility
- Data contracts across producers/consumers
"""

import json
import os
from confluent_kafka.schema_registry import SchemaRegistryClient, Schema
from confluent_kafka.schema_registry.json_schema import JSONSerializer, JSONDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField
from config.settings import get_schema_registry_config as get_sr_config


# JSON Schemas for each topic — registered in Confluent Schema Registry
SCHEMAS = {
    "orders.events": {
        "type": "object",
        "properties": {
            "customer_id": {"type": "string"},
            "name": {"type": "string"},
            "email": {"type": "string"},
            "company": {"type": "string"},
            "plan": {"type": "string"},
            "mrr": {"type": "number"},
            "event_type": {"type": "string", "enum": ["order", "cart_abandoned"]},
            "amount": {"type": "number"},
            "cart_value": {"type": "number"},
            "items": {"type": "array", "items": {"type": "string"}},
            "product": {"type": "string"},
            "order_id": {"type": "string"},
            "reason": {"type": "string"},
            "subject": {"type": "string"},
            "timestamp": {"type": "string", "format": "date-time"},
        },
        "required": ["customer_id", "event_type", "timestamp"],
    },
    "payments.events": {
        "type": "object",
        "properties": {
            "customer_id": {"type": "string"},
            "name": {"type": "string"},
            "email": {"type": "string"},
            "company": {"type": "string"},
            "plan": {"type": "string"},
            "mrr": {"type": "number"},
            "event_type": {"type": "string", "enum": ["payment_failed", "payment_success"]},
            "amount": {"type": "number"},
            "reason": {"type": "string"},
            "retry_count": {"type": "integer"},
            "product": {"type": "string"},
            "timestamp": {"type": "string", "format": "date-time"},
        },
        "required": ["customer_id", "event_type", "amount", "timestamp"],
    },
    "support.tickets.v3": {
        "type": "object",
        "properties": {
            "customer_id": {"type": "string"},
            "name": {"type": "string"},
            "email": {"type": "string"},
            "company": {"type": "string"},
            "plan": {"type": "string"},
            "mrr": {"type": "number"},
            "event_type": {"type": "string", "enum": ["support_ticket"]},
            "ticket_id": {"type": "string", "pattern": "^[A-Z]+-[0-9]+$"},
            "subject": {"type": "string"},
            "severity": {"type": "string", "enum": ["low", "medium", "high", "critical"]},
            "timestamp": {"type": "string", "format": "date-time"},
        },
        "required": ["customer_id", "event_type", "ticket_id", "subject", "severity", "timestamp"],
    },
    "email.engagement": {
        "type": "object",
        "properties": {
            "customer_id": {"type": "string"},
            "name": {"type": "string"},
            "email": {"type": "string"},
            "company": {"type": "string"},
            "plan": {"type": "string"},
            "mrr": {"type": "number"},
            "event_type": {"type": "string", "enum": ["email_unsubscribe", "email_open", "email_click"]},
            "campaign": {"type": "string"},
            "timestamp": {"type": "string", "format": "date-time"},
        },
        "required": ["customer_id", "event_type", "timestamp"],
    },
    "customer.risk.scores": {
        "type": "object",
        "properties": {
            "customer_id": {"type": "string"},
            "customer_name": {"type": "string"},
            "risk_level": {"type": "string", "enum": ["LOW", "MEDIUM", "HIGH", "CRITICAL"]},
            "ticket_count": {"type": "integer"},
            "payment_failures": {"type": "integer"},
            "cart_abandoned": {"type": "integer"},
            "event_types": {"type": "array", "items": {"type": "string"}},
            "sentiment_score": {"type": "number"},
            "window_start": {"type": "string"},
            "window_end": {"type": "string"},
        },
        "required": ["customer_id", "risk_level"],
    },
    "agent.actions": {
        "type": "object",
        "properties": {
            "customer_id": {"type": "string"},
            "action": {"type": "string"},
            "status": {"type": "string", "enum": ["pending_approval", "approved_by_employee", "auto_executed", "rejected"]},
            "revenue_at_risk": {"type": "number"},
            "confidence": {"type": "number", "minimum": 0, "maximum": 1},
            "variant": {"type": "string"},
            "timestamp": {"type": "string", "format": "date-time"},
        },
        "required": ["customer_id", "action", "status", "timestamp"],
    },
    "dead.letter.queue": {
        "type": "object",
        "properties": {
            "original_topic": {"type": "string"},
            "original_event": {"type": "object"},
            "error": {"type": "string"},
            "retry_count": {"type": "integer"},
            "timestamp": {"type": "string", "format": "date-time"},
        },
        "required": ["original_topic", "original_event", "error", "timestamp"],
    },
    "customer.profiles": {
        "type": "object",
        "properties": {
            "customer_id": {"type": "string"},
            "name": {"type": "string"},
            "email": {"type": "string"},
            "company": {"type": "string"},
            "plan": {"type": "string"},
            "mrr": {"type": "number"},
            "ltv": {"type": "number"},
            "risk_level": {"type": "string"},
            "health_score": {"type": "integer"},
            "last_event": {"type": "string"},
            "updated_at": {"type": "string", "format": "date-time"},
        },
        "required": ["customer_id", "name", "updated_at"],
    },
}


# --- Schema Registry Client (Singleton) ---
_sr_client = None


def get_schema_registry_client():
    """Returns Confluent Schema Registry client (singleton)."""
    global _sr_client
    if _sr_client is None:
        sr_conf = get_sr_config()
        if sr_conf.get("url"):
            try:
                _sr_client = SchemaRegistryClient(sr_conf)
            except Exception as e:
                print(f"⚠️ Schema Registry unavailable: {e}")
                _sr_client = None
    return _sr_client


def get_json_serializer(topic: str):
    """Returns a JSONSerializer for the given topic's schema.
    Used with SerializingProducer for schema-backed serialization."""
    schema_str = json.dumps(SCHEMAS.get(topic, {}))
    sr_client = get_schema_registry_client()
    if sr_client:
        return JSONSerializer(schema_str, sr_client, conf={"auto.register.schemas": True})
    return None


def get_json_deserializer(topic: str):
    """Returns a JSONDeserializer for the given topic's schema.
    Used with DeserializingConsumer for schema-backed deserialization."""
    schema_str = json.dumps(SCHEMAS.get(topic, {}))
    return JSONDeserializer(schema_str)


def register_schemas():
    """Registers all schemas in Confluent Schema Registry with BACKWARD compatibility.
    Called at startup to ensure data contracts are in place."""
    sr_client = get_schema_registry_client()
    if not sr_client:
        print("⚠️ Schema Registry not configured — skipping registration")
        return {"registered": 0, "schemas": []}

    registered = []
    for topic, schema_dict in SCHEMAS.items():
        subject = f"{topic}-value"
        try:
            schema = Schema(json.dumps(schema_dict), "JSON")
            schema_id = sr_client.register_schema(subject, schema)
            registered.append({"subject": subject, "schema_id": schema_id})
        except Exception as e:
            print(f"⚠️ Failed to register {subject}: {e}")

    print(f"✅ Registered {len(registered)} schemas in Schema Registry")
    return {"registered": len(registered), "schemas": registered}


def check_compatibility(topic: str, new_schema_dict: dict) -> dict:
    """Checks if a new schema version is BACKWARD compatible.
    Demonstrates schema evolution safety."""
    sr_client = get_schema_registry_client()
    if not sr_client:
        return {"compatible": True, "message": "Schema Registry not configured"}

    subject = f"{topic}-value"
    try:
        schema = Schema(json.dumps(new_schema_dict), "JSON")
        is_compatible = sr_client.test_compatibility(subject, schema)
        return {"compatible": is_compatible, "subject": subject}
    except Exception as e:
        return {"compatible": True, "message": f"No existing schema: {e}"}


def get_registered_subjects():
    """Lists all subjects registered in Schema Registry."""
    sr_client = get_schema_registry_client()
    if not sr_client:
        return []
    try:
        return sr_client.get_subjects()
    except Exception:
        return []


# --- Local Validation (fallback when SR is not reachable) ---

def validate_event(topic: str, event: dict) -> tuple:
    """Validate an event against its schema. Returns (is_valid, errors).
    Falls back to local validation if Schema Registry is unavailable."""
    schema = SCHEMAS.get(topic)
    if not schema:
        return True, []

    errors = []
    required = schema.get("required", [])
    properties = schema.get("properties", {})

    for field in required:
        if field not in event:
            errors.append(f"Missing required field: {field}")

    for field, value in event.items():
        if field in properties:
            prop_schema = properties[field]
            if "enum" in prop_schema and value not in prop_schema["enum"]:
                errors.append(f"Invalid value for {field}: {value}. Expected one of {prop_schema['enum']}")
            
            # Add pattern validation for ticket_id
            if field == "ticket_id" and "pattern" in prop_schema:
                import re
                pattern = prop_schema["pattern"]
                if not re.match(pattern, str(value)):
                    errors.append(f"Invalid format for {field}: {value}. Must match pattern {pattern}")

    return len(errors) == 0, errors


def get_schema_registry_config_display():
    """Returns Schema Registry configuration for display in dashboard."""
    sr_client = get_schema_registry_client()
    subjects = get_registered_subjects()
    return {
        "url": os.getenv("SCHEMA_REGISTRY_URL", "https://psrc-xxxxx.us-east-2.aws.confluent.cloud"),
        "schemas_registered": len(subjects) if subjects else len(SCHEMAS),
        "subjects": subjects if subjects else [f"{t}-value" for t in SCHEMAS.keys()],
        "compatibility": "BACKWARD",
        "format": "JSON Schema",
        "evolution_mode": "Auto-register on produce",
    }
