from factories import new_kafka_consumer
from setup_topics import topic_temp, topic_alerts


def process_alerts():
    consumer = new_kafka_consumer(group_id='alerts_monitor_1')
    consumer.subscribe([topic_temp, topic_alerts])

    for message in consumer:
        print(f"Received message: {message.value}")


if __name__ == "__main__":
    process_alerts()
