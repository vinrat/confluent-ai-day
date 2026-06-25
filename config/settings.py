import os
from dotenv import load_dotenv

load_dotenv()

# --- Kafka Config (from .env) ---
def get_kafka_config():
    return {
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "security.protocol": os.environ["KAFKA_SECURITY_PROTOCOL"],
        "sasl.mechanisms": os.environ["KAFKA_SASL_MECHANISMS"],
        "sasl.username": os.environ["KAFKA_SASL_USERNAME"],
        "sasl.password": os.environ["KAFKA_SASL_PASSWORD"],
        "client.id": os.getenv("KAFKA_CLIENT_ID", "revenueos-client"),
        "log_level": 3,  # Suppress telemetry info logs (0=EMERG, 3=ERR, 6=INFO, 7=DEBUG)
    }


def get_producer_config():
    """Idempotent producer config for exactly-once semantics."""
    config = get_kafka_config()
    config.update({
        "enable.idempotence": "true",
        "acks": "all",
        "retries": "5",
        "max.in.flight.requests.per.connection": "1",
    })
    return config


def get_transactional_producer_config(transactional_id="revenueos-tx"):
    """Transactional producer for exactly-once cross-topic writes."""
    config = get_producer_config()
    config["transactional.id"] = transactional_id
    return config


# --- Schema Registry Config ---
def get_schema_registry_config():
    """Returns Schema Registry connection config for serialization."""
    sr_url = os.getenv("SCHEMA_REGISTRY_URL", "")
    sr_key = os.getenv("SCHEMA_REGISTRY_API_KEY", "")
    sr_secret = os.getenv("SCHEMA_REGISTRY_API_SECRET", "")
    return {
        "url": sr_url,
        "basic.auth.user.info": f"{sr_key}:{sr_secret}" if sr_key else "",
    }


# --- Kafka Topics (from .env) ---
TOPICS = {
    "orders": os.getenv("TOPIC_ORDERS", "orders.events"),
    "payments": os.getenv("TOPIC_PAYMENTS", "payments.events"),
    "support": os.getenv("TOPIC_SUPPORT", "support.tickets.v3"),
    "email": os.getenv("TOPIC_EMAIL", "email.engagement"),
    "risk_scores": os.getenv("TOPIC_RISK_SCORES", "customer.risk.scores"),
    "agent_actions": os.getenv("TOPIC_AGENT_ACTIONS", "agent.actions"),
    "dlq": os.getenv("TOPIC_DLQ", "dead.letter.queue"),
    "customer_profiles": os.getenv("TOPIC_CUSTOMER_PROFILES", "customer.profiles"),
    "ticket_summary": os.getenv("TOPIC_TICKET_SUMMARY", "support.tickets.summary"),
    "rag_support": os.getenv("TOPIC_RAG_SUPPORT", "rag.support.tickets.v1"),
    "rag_retention": os.getenv("TOPIC_RAG_RETENTION", "rag.retention.tickets.v1"),
    "retention_responses": os.getenv("TOPIC_RETENTION_RESPONSES", "retention.responses.v1"),
    "support_responses": os.getenv("TOPIC_SUPPORT_RESPONSES", "support.responses.v1"),
}

# --- AWS Bedrock (from .env) ---
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID")
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY")
AWS_SESSION_TOKEN = os.getenv("AWS_SESSION_TOKEN")
BEDROCK_MODEL_ID = os.getenv("BEDROCK_MODEL_ID", "anthropic.claude-3-5-sonnet-20241022-v2:0")
