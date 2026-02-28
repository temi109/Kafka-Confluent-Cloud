from dotenv import load_dotenv
import os
from confluent_kafka import Producer
import logging
from datetime import datetime, timedelta
import time
import json

# Set up logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)

logger = logging.getLogger(__name__)

load_dotenv()

def setup_kafka_producer(**config):

    try:
        KAKFA_API_KEY = os.getenv("KAKFA_API_KEY")
        KAKFA_API_SECRET = os.getenv("KAKFA_API_SECRET")
        KAKFA_BOOTSTRAP_SERVERS = os.getenv("KAKFA_BOOTSTRAP_SERVERS")

        kafka_config = {
                "bootstrap.servers": KAKFA_BOOTSTRAP_SERVERS,
                "security.protocol": "SASL_SSL",
                "sasl.mechanisms": "PLAIN",
                "sasl.username": KAKFA_API_KEY,
                "sasl.password": KAKFA_API_SECRET,
                'client.id': 'transactions-producer',
                "acks": "all",
                "enable.idempotence": True,
                "retries": 5,
                "batch.size": 16384,
                "linger.ms": 5,
                # 'compression.type': 'gzip'
            }

        producer = Producer(kafka_config)

        logger.info("Kafka producer created successfully.")
        return producer

    except Exception as e:
        logger.error(f"Error creating Kafka producer: {e}")
        raise

producer = setup_kafka_producer()


def delivery_report(err, msg):
    """Called once for each message produced to indicate delivery result."""
    if err is not None:
        logger.error(f"Message delivery failed: {err}")
    else:
        logger.info(f"Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")

def produce_messages(producer):

    for i in range(10):
        try:
            key = f"key-{i}"
            timestamp = datetime.now().strftime("%b %d %Y, %H:%M:%S")
            value = json.dumps({"transaction_id": i, "amount": 100 + i,"timestamp": timestamp,
                                "message": f"Transaction {i} completed successfully."})
            
            # Send message to Kafka topic
            topic = "transactions"

            producer.produce(
                topic=topic,
                key=key, #Key is optional but can be used for partitioning and message ordering
                value=value.encode("utf-8"),
                on_delivery=delivery_report
                )
            
            # Poll to trigger delivery report callbacks
            producer.poll(0)

            # Optional: Add a small delay between messages
            time.sleep(1)



        except Exception as e:
            logger.error(f"Error producing message {i}: {e}")

        
        

    # Flush any remaining messages in the producer
    producer.flush()
    logger.info(f"Produced 10 logs to topic {topic}")

if __name__ == "__main__":
    produce_messages(producer)