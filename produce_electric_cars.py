import csv
import json
from kafka import KafkaProducer

# Kafka configuration
KAFKA_BROKER = 'localhost:9092'
TOPIC_NAME = 'electric_cars'

# Initialize Kafka producer
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Path to your CSV file
csv_file_path = 'pyspark/input/EV_Stock.csv'

# Read CSV and send each row as JSON to Kafka
try:
    with open(csv_file_path, mode='r', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        row_count = 0
        for row in reader:
            producer.send(TOPIC_NAME, row)
            row_count += 1
            if row_count % 100 == 0:
                print(f"Sent {row_count} rows...")
        
    producer.flush()
    print(f"Successfully sent {row_count} rows to Kafka topic: {TOPIC_NAME}")
    
except FileNotFoundError:
    print(f"Error: Could not find file at {csv_file_path}")
except Exception as e:
    print(f"Error: {e}")
finally:
    producer.close()
