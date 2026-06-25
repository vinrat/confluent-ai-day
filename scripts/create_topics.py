"""Creates all required Kafka topics for RevenueOS with proper configurations.
Demonstrates:
- Log compaction for customer.profiles (streaming state store)
- Retention policies per topic
- Proper partitioning strategy
"""
import sys
import os
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from confluent_kafka.admin import AdminClient, NewTopic, ConfigResource, ResourceType
from config.settings import get_kafka_config, TOPICS


# Topic configurations: {topic_name: {partitions, config_overrides}}
TOPIC_CONFIGS = {
    TOPICS["orders"]: {"partitions": 6, "config": {"retention.ms": "604800000"}},  # 7 days
    TOPICS["payments"]: {"partitions": 6, "config": {"retention.ms": "604800000"}},
    TOPICS["support"]: {"partitions": 6, "config": {"retention.ms": "604800000"}},
    TOPICS["email"]: {"partitions": 6, "config": {"retention.ms": "604800000"}},
    TOPICS["risk_scores"]: {"partitions": 6, "config": {"retention.ms": "259200000"}},  # 3 days
    TOPICS["agent_actions"]: {"partitions": 6, "config": {"retention.ms": "2592000000"}},  # 30 days (audit trail)
    TOPICS["dlq"]: {"partitions": 3, "config": {"retention.ms": "2592000000"}},  # 30 days
    # Compacted topic — retains only the latest value per key (customer_id)
    # Acts as a streaming materialized view of customer state
    TOPICS["customer_profiles"]: {
        "partitions": 6,
        "config": {
            "cleanup.policy": "compact",
            "min.compaction.lag.ms": "60000",  # Keep messages for at least 1 min before compacting
            "delete.retention.ms": "86400000",  # Keep tombstones for 1 day
            "segment.ms": "300000",  # Roll segments every 5 min for faster compaction
        },
    },
}


def create_topics():
    config = get_kafka_config()
    admin = AdminClient({
        "bootstrap.servers": config["bootstrap.servers"],
        "security.protocol": config["security.protocol"],
        "sasl.mechanisms": config["sasl.mechanisms"],
        "sasl.username": config["sasl.username"],
        "sasl.password": config["sasl.password"],
    })

    new_topics = []
    for topic, conf in TOPIC_CONFIGS.items():
        nt = NewTopic(
            topic,
            num_partitions=conf["partitions"],
            replication_factor=3,
            config=conf.get("config", {}),
        )
        new_topics.append(nt)

    print("🚀 Creating RevenueOS topics in Confluent Cloud...")
    print("=" * 55)
    futures = admin.create_topics(new_topics)

    for topic, future in futures.items():
        try:
            future.result()
            cleanup = TOPIC_CONFIGS.get(topic, {}).get("config", {}).get("cleanup.policy", "delete")
            print(f"  ✅ {topic} (cleanup={cleanup})")
        except Exception as e:
            if "TOPIC_ALREADY_EXISTS" in str(e):
                print(f"  ⚠️  {topic} (already exists)")
            else:
                print(f"  ❌ {topic}: {e}")

    print("=" * 55)
    print(f"✅ {len(TOPIC_CONFIGS)} topics configured")
    print(f"   • {len(TOPIC_CONFIGS) - 1} with time-based retention (delete)")
    print(f"   • 1 with log compaction (customer.profiles)")
    print(f"   • All partitioned by customer_id for ordering guarantees")


if __name__ == "__main__":
    create_topics()
