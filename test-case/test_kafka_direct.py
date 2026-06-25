#!/usr/bin/env python3
"""
Test direct Kafka connection and production
"""

import os
import json
import time
from confluent_kafka import Producer, Consumer, TopicPartition

def test_kafka_connection():
    """Test if we can connect and produce to Kafka"""
    
    print("🔌 Testing Direct Kafka Connection")
    print("=" * 50)
    
    # Get config from environment
    config = {
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "pkc-921jm.us-east-2.aws.confluent.cloud:9092"),
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": os.getenv("KAFKA_SASL_USERNAME", "FYY3TFKSNBUAWOFD"),
        "sasl.password": os.getenv("KAFKA_SASL_PASSWORD", "cflt5p6vtClaxcWW9+cAFHQZFUL8IGcfjaIlnBUbbFV+1qQ94qHyrM2BW+khf2EQ"),
        "client.id": "debug-producer-test"
    }
    
    print(f"📊 Kafka Config:")
    print(f"   Bootstrap: {config['bootstrap.servers']}")
    print(f"   Username: {config['sasl.username']}")
    print(f"   Password: {'*' * len(config['sasl.password'])}")
    
    try:
        # Test connection with producer
        print(f"\n🚀 Creating producer...")
        producer = Producer(config)
        
        # Create a simple test message
        test_message = {
            "test": True,
            "timestamp": time.time(),
            "message": "Direct Kafka connection test"
        }
        
        topic = "support.tickets.clean"
        print(f"📨 Producing test message to: {topic}")
        print(f"   Message: {test_message}")
        
        # Produce message
        def delivery_callback(err, msg):
            if err:
                print(f"❌ Delivery failed: {err}")
            else:
                print(f"✅ Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")
        
        producer.produce(
            topic=topic,
            key="test-key",
            value=json.dumps(test_message),
            callback=delivery_callback
        )
        
        print(f"⏳ Flushing producer (waiting for delivery)...")
        producer.flush(timeout=30)
        
        # Now check if the message appeared
        print(f"\n🔍 Checking if message appeared in topic...")
        
        consumer_config = config.copy()
        consumer_config["group.id"] = "debug-test-consumer"
        consumer_config["auto.offset.reset"] = "latest"
        consumer_config["enable.auto.commit"] = "false"
        
        consumer = Consumer(consumer_config)
        
        # Check watermarks
        tp = TopicPartition(topic, 0)
        low, high = consumer.get_watermark_offsets(tp, timeout=10)
        
        print(f"📊 Topic watermarks after production:")
        print(f"   Low: {low}, High: {high}")
        print(f"   Messages: {high - low}")
        
        if high > low:
            print(f"🎉 SUCCESS: Message reached Kafka!")
            
            # Try to read it back
            consumer.assign([TopicPartition(topic, 0, high - 1)])  # Read last message
            
            msg = consumer.poll(5.0)
            if msg and not msg.error():
                value = json.loads(msg.value().decode('utf-8'))
                print(f"📖 Read back message: {value}")
            else:
                print(f"⚠️  Couldn't read back the message")
                
        else:
            print(f"❌ FAILED: Message did not reach Kafka")
            print(f"💡 This explains why Flink has no data to process")
            
        consumer.close()
        
    except Exception as e:
        print(f"❌ Kafka connection failed: {e}")
        import traceback
        traceback.print_exc()
        
        print(f"\n💡 Troubleshooting:")
        print(f"   1. Check Confluent Cloud cluster is running")
        print(f"   2. Verify API credentials are correct") 
        print(f"   3. Check if topics exist in Confluent Cloud")
        print(f"   4. Verify network connectivity")

if __name__ == "__main__":
    test_kafka_connection()