import os
import json
import time
import uuid
import random
import argparse
import signal
import sys
from datetime import datetime
from dotenv import load_dotenv
from faker import Faker
from kafka import KafkaProducer

# Load environment variables
load_dotenv()

# Initialize Faker
fake = Faker()

# Configuration
KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("PRODUCER_TOPIC", "ecommerce_clickstream")

# Define lists for mock data generation
EVENT_TYPES = ['page_view', 'view_item', 'add_to_cart', 'remove_from_cart', 'wishlist', 'checkout', 'purchase', 'search']
EVENT_WEIGHTS = [0.35, 0.25, 0.15, 0.05, 0.08, 0.05, 0.04, 0.08]  # Realistis: page_view paling banyak, purchase paling sedikit

CATEGORIES = {
    'electronics': ['laptop', 'smartphone', 'tablet', 'headphones', 'smartwatch', 'camera'],
    'fashion': ['tshirt', 'jeans', 'jacket', 'sneakers', 'dress', 'hat'],
    'home_living': ['sofa', 'lamp', 'table', 'chair', 'rug', 'cookware'],
    'beauty': ['lipstick', 'perfume', 'foundation', 'skincare', 'shampoo'],
    'books': ['fiction', 'non-fiction', 'sci-fi', 'biography', 'textbook']
}

REFERRERS = ['google.com', 'facebook.com', 'instagram.com', 'direct', 'newsletter', 'youtube.com', 'twitter.com']
DEVICES = ['mobile', 'mobile', 'desktop', 'desktop', 'tablet'] # Lebih condong ke mobile/desktop
LOCATIONS = ['Jakarta, ID', 'Surabaya, ID', 'Bandung, ID', 'Medan, ID', 'Makassar, ID', 'Semarang, ID', 'Yogyakarta, ID']

# Active sessions and users tracking to simulate continuous user journeys
active_sessions = []
MAX_ACTIVE_SESSIONS = 100

def generate_session():
    return {
        "session_id": f"sess_{uuid.uuid4().hex[:12]}",
        "user_id": f"user_{random.randint(1000, 9999)}",
        "device_type": random.choice(DEVICES),
        "geo_location": random.choice(LOCATIONS),
        "referrer": random.choice(REFERRERS)
    }

def get_or_create_session():
    # Maintain active sessions list
    if len(active_sessions) < MAX_ACTIVE_SESSIONS:
        session = generate_session()
        active_sessions.append(session)
        return session
    
    # 90% chance to reuse session, 10% chance to create new one (simulating user leaving and new user coming)
    if random.random() < 0.10:
        idx = random.randint(0, len(active_sessions) - 1)
        active_sessions[idx] = generate_session()
        return active_sessions[idx]
    
    return random.choice(active_sessions)

def generate_click_event():
    session = get_or_create_session()
    event_type = random.choices(EVENT_TYPES, weights=EVENT_WEIGHTS, k=1)[0]
    
    category = random.choice(list(CATEGORIES.keys()))
    product = random.choice(CATEGORIES[category])
    product_id = f"prod_{category[:3]}_{random.randint(100, 999)}"
    
    # Prices based on category
    if category == 'electronics':
        price = round(random.uniform(50.0, 1500.0), 2)
    elif category == 'fashion':
        price = round(random.uniform(15.0, 150.0), 2)
    elif category == 'home_living':
        price = round(random.uniform(20.0, 500.0), 2)
    elif category == 'beauty':
        price = round(random.uniform(10.0, 100.0), 2)
    else: # books
        price = round(random.uniform(5.0, 50.0), 2)

    page_url = f"https://www.tokoonline.com/categories/{category}/products/{product}"
    if event_type == 'search':
        page_url = f"https://www.tokoonline.com/search?q={product}"
        product_id = "N/A"
        price = 0.0

    return {
        "event_id": str(uuid.uuid4()),
        "user_id": session["user_id"],
        "session_id": session["session_id"],
        "event_type": event_type,
        "product_id": product_id,
        "product_category": category if event_type != 'search' else "N/A",
        "product_price": price,
        "page_url": page_url,
        "referrer": session["referrer"],
        "device_type": session["device_type"],
        "geo_location": session["geo_location"],
        "timestamp": datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    }

class GracefulKiller:
    kill_now = False
    def __init__(self):
        signal.signal(signal.SIGINT, self.exit_gracefully)
        signal.signal(signal.SIGTERM, self.exit_gracefully)

    def exit_gracefully(self, signum, frame):
        print("\nShutdown signal received. Closing producer...")
        self.kill_now = True

def main():
    parser = argparse.ArgumentParser(description="E-Commerce Clickstream Data Generator")
    parser.add_argument("--rate", type=float, default=30.0, help="Base events per second (default: 30)")
    parser.add_argument("--burst", action="store_true", help="Enable Flash Sale Burst Mode (simulates high load)")
    parser.add_argument("--duration", type=int, default=0, help="Run duration in seconds (0 = infinite)")
    
    args = parser.parse_args()
    
    killer = GracefulKiller()
    
    print(f"Connecting to Kafka broker: {KAFKA_BROKER}")
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BROKER,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            acks=1, # Wait for leader to ack
            retries=5
        )
        print("Connected to Kafka successfully.")
    except Exception as e:
        print(f"Error connecting to Kafka: {e}")
        print("Falling back to console-only output (dry run mode)")
        producer = None

    base_rate = args.rate
    if args.burst:
        print("🔥 FLASH SALE BURST MODE ACTIVE!")
        base_rate = args.rate * 5  # 5x throughput
        
    interval = 1.0 / base_rate
    
    print(f"Starting event generation. Sending to topic '{TOPIC}' at {base_rate} events/sec...")
    
    start_time = time.time()
    sent_count = 0
    last_report_time = time.time()
    
    while not killer.kill_now:
        # Check duration limit
        if args.duration > 0 and (time.time() - start_time) >= args.duration:
            print(f"Duration limit reached ({args.duration}s). Stopping.")
            break
            
        event = generate_click_event()
        
        # Simulate flash sale burst spike dynamically (every 20s if in burst mode)
        if args.burst and int(time.time() - start_time) % 20 < 5:
            # Generate additional events for the flash sale spike
            for _ in range(random.randint(2, 5)):
                burst_event = generate_click_event()
                # 80% checkout/purchase on burst spikes
                burst_event["event_type"] = random.choice(["add_to_cart", "checkout", "purchase"])
                if producer:
                    producer.send(TOPIC, value=burst_event)
                sent_count += 1
        
        if producer:
            producer.send(TOPIC, value=event)
        else:
            # Console dry run
            event_json = json.dumps(event)
            print(event_json)
            
            # Save to a local file for easy viewing without Kafka
            try:
                os.makedirs("data", exist_ok=True)
                with open("data/clickstream_log.json", "a") as f:
                    f.write(event_json + "\n")
            except Exception as fe:
                pass
            
        sent_count += 1
        
        # Periodical reporting (every 5 seconds)
        now = time.time()
        if now - last_report_time >= 5.0:
            elapsed = now - last_report_time
            rate = sent_count / elapsed
            print(f"[{datetime.now().strftime('%H:%M:%S')}] Sent {sent_count} events (Avg: {rate:.1f} events/sec)")
            sent_count = 0
            last_report_time = now
            
        time.sleep(interval)

    if producer:
        producer.flush()
        producer.close()
    print("Producer stopped.")

if __name__ == "__main__":
    main()
