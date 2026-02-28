from dotenv import load_dotenv
import os
import logging
from datetime import datetime, timedelta
import time
import json
from confluent_kafka import Consumer, KafkaException

# Set up logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)

logger = logging.getLogger(__name__)

load_dotenv()

KAKFA_API_KEY = os.getenv("KAKFA_API_KEY")
KAKFA_API_SECRET = os.getenv("KAKFA_API_SECRET")
KAKFA_BOOTSTRAP_SERVERS = os.getenv("KAKFA_BOOTSTRAP_SERVERS")

consumer_config = {
    "bootstrap.servers": KAKFA_BOOTSTRAP_SERVERS,
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "PLAIN",
    "sasl.username": KAKFA_API_KEY,
    "sasl.password": KAKFA_API_SECRET,
    "client.id": "transactions-consumer",
    "group.id": "transactions-consumer-group",
    "auto.offset.reset": "earliest", # Replay from the beginning of the topic if no committed offsets are found
    "enable.auto.commit": False, # Disable auto-commit to manage offsets manually
    "fetch.min.bytes": 1024, # Minimum amount of data the server should return for a fetch request
}

# Initialize the Kafka consumer

topic = "transactions"

consumer = Consumer(consumer_config)
consumer.subscribe([topic])


try:
    print(f"Subscribed to topic: {topic}")

    while True:
        msg = consumer.poll(1.0)  # Poll for messages with a timeout of 1 second

        if msg is None:
            continue  # No message received, continue polling
        if msg.error():
            logger.error(f"Consumer error: {msg.error()}")
            # Handle any errors. including end of partition event (EOF)
            raise KafkaException(msg.error())

        # Process the message
        logger.info(f"Received message: {msg.value().decode('utf-8')} from topic: {msg.topic()} at offset: {msg.offset()}")

        # Manually commit the offset after processing the message
        consumer.commit(msg)
    
    
except KafkaException as e:
    logger.error(f"Kafka error: {e}") 

except KeyboardInterrupt as e:
    logger.info("Consumer interrupted by user")
    raise

finally:
    consumer.close()