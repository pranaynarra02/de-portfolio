"""
Kafka Producer for Web Events

Generates realistic web events (page views, clicks, add to cart, purchases)
and publishes them to Kafka for real-time processing.
"""
import json
import random
import time
import uuid
from datetime import datetime
from typing import Dict, List, Any
from kafka import KafkaProducer
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class WebEventsProducer:
    """Produces web events to Kafka"""

    def __init__(
        self,
        bootstrap_servers: str = 'localhost:9092',
        topic: str = 'web_events',
        delay_range: tuple = (0.01, 0.5)
    ):
        """
        Initialize the producer

        Args:
            bootstrap_servers: Kafka broker addresses
            topic: Topic to publish to
            delay_range: Min/max seconds between events
        """
        self.topic = topic
        self.delay_range = delay_range

        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            acks=1,
            compression_type='snappy',
            retries=3
        )

        # Event configuration
        self.event_types = ['page_view', 'click', 'add_to_cart', 'purchase', 'remove_from_cart']
        self.pages = [
            '/home',
            '/products',
            '/product/123',
            '/product/456',
            '/category/electronics',
            '/search?q=laptop',
            '/cart',
            '/checkout',
            '/account',
            '/about'
        ]
        self.referrers = [
            None,  # Direct
            'https://google.com',
            'https://facebook.com',
            'https://twitter.com',
            'https://linkedin.com'
        ]
        self.devices = ['desktop', 'mobile', 'tablet']
        self.browsers = ['Chrome', 'Firefox', 'Safari', 'Edge']
        self.countries = ['US', 'UK', 'CA', 'DE', 'FR', 'JP', 'AU']

        # User pool (simulate returning users)
        self.users = [f'user_{i}' for i in range(1, 1001)]

        # Product catalog
        self.products = [
            {'id': 'P001', 'name': 'Laptop', 'category': 'Electronics', 'price': 999.99},
            {'id': 'P002', 'name': 'Mouse', 'category': 'Electronics', 'price': 29.99},
            {'id': 'P003', 'name': 'Keyboard', 'category': 'Electronics', 'price': 79.99},
            {'id': 'P004', 'name': 'Monitor', 'category': 'Electronics', 'price': 299.99},
            {'id': 'P005', 'name': 'Headphones', 'category': 'Audio', 'price': 149.99},
            {'id': 'P006', 'name': 'Desk Chair', 'category': 'Furniture', 'price': 199.99},
        ]

        logger.info(f"WebEventsProducer initialized for topic: {topic}")

    def generate_event(self) -> Dict[str, Any]:
        """Generate a realistic web event"""
        user_id = random.choice(self.users)
        event_type = self._get_weighted_event_type()
        timestamp = datetime.utcnow().isoformat() + 'Z'

        event = {
            'event_id': str(uuid.uuid4()),
            'event_type': event_type,
            'user_id': user_id,
            'session_id': self._get_session_id(user_id),
            'timestamp': timestamp,
            'device': random.choice(self.devices),
            'browser': random.choice(self.browsers),
            'country': random.choice(self.countries),
            'referrer': random.choice(self.referrers),
        }

        # Add event-specific fields
        if event_type == 'page_view':
            event['page'] = random.choice(self.pages)
            event['time_on_page'] = random.randint(5, 300)

        elif event_type == 'click':
            event['page'] = random.choice(self.pages)
            event['element'] = random.choice(['button', 'link', 'image', 'banner'])
            event['element_id'] = f"elem_{random.randint(1, 100)}"

        elif event_type in ['add_to_cart', 'remove_from_cart']:
            product = random.choice(self.products)
            event['product_id'] = product['id']
            event['product_name'] = product['name']
            event['category'] = product['category']
            event['price'] = product['price']
            event['quantity'] = random.randint(1, 5)
            event['page'] = '/cart'

        elif event_type == 'purchase':
            event['page'] = '/checkout'
            # Generate cart with multiple items
            num_items = random.randint(1, 5)
            cart_items = []
            total = 0

            for _ in range(num_items):
                product = random.choice(self.products)
                quantity = random.randint(1, 3)
                item_total = product['price'] * quantity
                total += item_total

                cart_items.append({
                    'product_id': product['id'],
                    'product_name': product['name'],
                    'quantity': quantity,
                    'price': product['price'],
                    'item_total': item_total
                })

            event['cart_items'] = cart_items
            event['total_amount'] = round(total, 2)
            event['item_count'] = num_items
            event['payment_method'] = random.choice(['credit_card', 'paypal', 'apple_pay'])
            event['shipping_method'] = random.choice(['standard', 'express', 'overnight'])

        return event

    def _get_weighted_event_type(self) -> str:
        """Get event type with realistic probability distribution"""
        weights = {
            'page_view': 50,
            'click': 30,
            'add_to_cart': 10,
            'remove_from_cart': 5,
            'purchase': 5
        }

        events = list(weights.keys())
        weights_list = list(weights.values())

        return random.choices(events, weights=weights_list)[0]

    def _get_session_id(self, user_id: str) -> str:
        """Generate or return existing session ID for user"""
        # Simple session simulation - in production, use session store
        if not hasattr(self, 'sessions'):
            self.sessions = {}

        if user_id not in self.sessions or random.random() < 0.1:  # 10% chance of new session
            self.sessions[user_id] = f"session_{uuid.uuid4().hex[:8]}"

        return self.sessions[user_id]

    def produce(self, num_events: int = None, run_forever: bool = False):
        """
        Produce events to Kafka

        Args:
            num_events: Number of events to produce (None for infinite)
            run_forever: If True, ignore num_events and run forever
        """
        logger.info(f"Starting producer for topic: {self.topic}")

        try:
            count = 0
            while run_forever or (num_events and count < num_events):
                event = self.generate_event()

                # Send event with user_id as key for partitioning
                future = self.producer.send(
                    self.topic,
                    value=event,
                    key=event['user_id']
                )

                # Optional: callback for delivery reports
                future.add_callback(self._on_send_success, event=event)
                future.add_errback(self._on_send_error, event=event)

                count += 1

                if count % 100 == 0:
                    logger.info(f"Produced {count} events")

                # Random delay between events
                time.sleep(random.uniform(*self.delay_range))

        except KeyboardInterrupt:
            logger.info("Producer stopped by user")
        finally:
            self.producer.flush()
            logger.info(f"Finished producing {count} events")

    def _on_send_success(self, metadata, event):
        """Callback for successful message delivery"""
        pass  # Could log or collect metrics here

    def _on_send_error(self, exception, event):
        """Callback for failed message delivery"""
        logger.error(f"Failed to send event: {exception}")


class TransactionProducer:
    """Produces transaction events to Kafka"""

    def __init__(
        self,
        bootstrap_servers: str = 'localhost:9092',
        topic: str = 'transactions'
    ):
        self.topic = topic
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            acks='all',
            retries=3
        )
        self.users = [f'user_{i}' for i in range(1, 501)]

    def generate_transaction(self) -> Dict[str, Any]:
        """Generate a transaction event"""
        return {
            'transaction_id': str(uuid.uuid4()),
            'user_id': random.choice(self.users),
            'amount': round(random.uniform(10, 1000), 2),
            'currency': random.choice(['USD', 'EUR', 'GBP']),
            'timestamp': datetime.utcnow().isoformat() + 'Z',
            'status': random.choice(['pending', 'completed', 'failed']),
            'merchant': random.choice([
                'Amazon', 'Netflix', 'Uber', 'Starbucks',
                'Apple Store', 'Target', 'Best Buy'
            ]),
            'category': random.choice([
                'electronics', 'entertainment', 'transport',
                'food', 'shopping', 'other'
            ])
        }

    def produce(self, num_transactions: int = None, run_forever: bool = False):
        """Produce transaction events"""
        count = 0
        try:
            while run_forever or (num_transactions and count < num_transactions):
                transaction = self.generate_transaction()
                self.producer.send(self.topic, value=transaction)
                count += 1
                time.sleep(random.uniform(0.1, 1))
        except KeyboardInterrupt:
            logger.info("Transaction producer stopped")
        finally:
            self.producer.flush()


class IoTSensorProducer:
    """Produces IoT sensor readings to Kafka"""

    def __init__(
        self,
        bootstrap_servers: str = 'localhost:9092',
        topic: str = 'iot_sensors'
    ):
        self.topic = topic
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            compression_type='lz4'
        )
        self.sensors = [f'sensor_{i}' for i in range(1, 101)]

    def generate_reading(self) -> Dict[str, Any]:
        """Generate IoT sensor reading"""
        sensor_id = random.choice(self.sensors)

        reading = {
            'sensor_id': sensor_id,
            'timestamp': datetime.utcnow().isoformat() + 'Z',
            'temperature': round(random.uniform(15, 35), 2),
            'humidity': round(random.uniform(30, 80), 2),
            'pressure': round(random.uniform(980, 1030), 2),
            'battery': round(random.uniform(10, 100), 1),
            'status': random.choice(['online', 'offline', 'maintenance'], weights=[95, 4, 1])
        }

        # Alert condition
        if reading['temperature'] > 30 or reading['battery'] < 20:
            reading['alert'] = True
            reading['alert_type'] = 'high_temp' if reading['temperature'] > 30 else 'low_battery'
        else:
            reading['alert'] = False

        return reading

    def produce(self, run_forever: bool = True):
        """Produce sensor readings"""
        count = 0
        try:
            while run_forever:
                reading = self.generate_reading()
                self.producer.send(self.topic, key=reading['sensor_id'], value=reading)
                count += 1
                if count % 1000 == 0:
                    logger.info(f"Produced {count} sensor readings")
                time.sleep(0.1)
        except KeyboardInterrupt:
            logger.info("IoT producer stopped")
        finally:
            self.producer.flush()


def main():
    """Main entry point"""
    import argparse

    parser = argparse.ArgumentParser(description='Kafka Event Producer')
    parser.add_argument('--type', choices=['web', 'transaction', 'iot'],
                       default='web', help='Type of producer')
    parser.add_argument('--topic', default='web_events', help='Kafka topic')
    parser.add_argument('--servers', default='localhost:9092',
                       help='Kafka bootstrap servers')
    parser.add_argument('--count', type=int, help='Number of events to produce')
    parser.add_argument('--forever', action='store_true',
                       help='Run indefinitely')

    args = parser.parse_args()

    if args.type == 'web':
        producer = WebEventsProducer(
            bootstrap_servers=args.servers,
            topic=args.topic
        )
        producer.produce(num_events=args.count, run_forever=args.forever)

    elif args.type == 'transaction':
        producer = TransactionProducer(
            bootstrap_servers=args.servers,
            topic=args.topic
        )
        producer.produce(num_events=args.count, run_forever=args.forever)

    elif args.type == 'iot':
        producer = IoTSensorProducer(
            bootstrap_servers=args.servers,
            topic=args.topic
        )
        producer.produce(run_forever=True)


if __name__ == '__main__':
    main()
