import os
import json
import time
import random
import uuid
import argparse
from datetime import datetime
from dotenv import load_dotenv
from kafka import KafkaProducer

# Load environment variables
load_dotenv()

KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("PRODUCER_TOPIC", "ecommerce_clickstream")

def create_valid_event():
    return {
        "event_id": str(uuid.uuid4()),
        "user_id": f"user_{random.randint(1000, 9999)}",
        "session_id": f"sess_{uuid.uuid4().hex[:12]}",
        "event_type": "view_item",
        "product_id": f"prod_ele_{random.randint(100, 999)}",
        "product_category": "electronics",
        "product_price": round(random.uniform(50.0, 500.0), 2),
        "page_url": "https://www.tokoonline.com/categories/electronics",
        "referrer": "google.com",
        "device_type": "mobile",
        "geo_location": "Jakarta, ID",
        "timestamp": datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    }

def inject_corrupt_events(producer, count, error_rate=0.5):
    print(f"Injecting {count} events with ~{error_rate*100}% corrupt events into topic '{TOPIC}'...")
    
    for i in range(count):
        is_corrupt = random.random() < error_rate
        
        if not is_corrupt:
            # Send valid event
            event = create_valid_event()
            payload = json.dumps(event).encode('utf-8')
            producer.send(TOPIC, value=payload)
            print(f"[{i+1}/{count}] Sent VALID event")
        else:
            # Create a corrupt event
            corruption_type = random.choice([
                'malformed_json', 
                'missing_user_id', 
                'missing_timestamp', 
                'wrong_price_type',
                'invalid_timestamp_format'
            ])
            
            if corruption_type == 'malformed_json':
                payload = b"{malformed_json_string : 'missing_quotes_and_brackets_everywhere"
                producer.send(TOPIC, value=payload)
                print(f"[{i+1}/{count}] Sent CORRUPT event: Malformed JSON")
                
            elif corruption_type == 'missing_user_id':
                event = create_valid_event()
                # Missing or null user_id
                if random.random() < 0.5:
                    event.pop("user_id")
                else:
                    event["user_id"] = None
                payload = json.dumps(event).encode('utf-8')
                producer.send(TOPIC, value=payload)
                print(f"[{i+1}/{count}] Sent CORRUPT event: Missing user_id")
                
            elif corruption_type == 'missing_timestamp':
                event = create_valid_event()
                # Missing timestamp
                event.pop("timestamp")
                payload = json.dumps(event).encode('utf-8')
                producer.send(TOPIC, value=payload)
                print(f"[{i+1}/{count}] Sent CORRUPT event: Missing timestamp")
                
            elif corruption_type == 'wrong_price_type':
                event = create_valid_event()
                # Price is a string instead of float
                event["product_price"] = "sangat_mahal_sekali"
                payload = json.dumps(event).encode('utf-8')
                producer.send(TOPIC, value=payload)
                print(f"[{i+1}/{count}] Sent CORRUPT event: Wrong price type (string)")
                
            elif corruption_type == 'invalid_timestamp_format':
                event = create_valid_event()
                # Timestamp in wrong format
                event["timestamp"] = "14 July 2026 19:30:00"
                payload = json.dumps(event).encode('utf-8')
                producer.send(TOPIC, value=payload)
                print(f"[{i+1}/{count}] Sent CORRUPT event: Invalid timestamp format")
                
        time.sleep(0.1)
    
    producer.flush()
    print("Injection finished.")

def main():
    parser = argparse.ArgumentParser(description="E-Commerce Clickstream Data Quality Test Injector")
    parser.add_argument("--count", type=int, default=50, help="Total events to send (default: 50)")
    parser.add_argument("--error-rate", type=float, default=0.4, help="Ratio of bad/corrupt events (default: 0.4)")
    args = parser.parse_args()

    print(f"Connecting to Kafka broker: {KAFKA_BROKER}")
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BROKER,
            acks=1
        )
        inject_corrupt_events(producer, args.count, args.error_rate)
        producer.close()
    except Exception as e:
        print(f"Error connecting to Kafka: {e}")
        print("Make sure Kafka is running on localhost:9092")

if __name__ == "__main__":
    main()
