"""Send fake prices to Kafka, to see how the cluster behaves under load."""

import json
import os
import random
import time
from datetime import datetime, timezone
from itertools import cycle

from confluent_kafka import Producer

KAFKA_SERVERS = os.environ["KAFKA_SERVERS"]
TOPIC = os.getenv("TOPIC", "prices_ticks")
MESSAGES_PER_SECOND = int(os.getenv("MESSAGES_PER_SECOND", "500"))

# symbol: (average price, volatility)
COINS = {"BTC": (68000, 1.2), "ETH": (3500, 1.8), "SOL": (180, 3.5)}


def fake_tick(symbol: str) -> dict:
    """Draw a random price around the average of the coin."""
    average, volatility = COINS[symbol]
    return {
        "symbol": symbol,
        "event_time": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "price": round(random.gauss(average, average * 0.003 * volatility), 6),
        "volume": round(abs(random.gauss(10, 5)), 6),
        "source": "load_generator",
    }


def main() -> None:
    producer = Producer({
        "bootstrap.servers": KAFKA_SERVERS,
        "acks": "1",
        "compression.type": "lz4",
        "linger.ms": 50,
        "queue.buffering.max.messages": 200000,
    })

    # Choosing the partition ourselves spreads the load evenly.
    partitions = cycle(producer.list_topics(TOPIC, timeout=10).topics[TOPIC].partitions)
    symbols = cycle(COINS)

    while True:
        start = time.time()
        for _ in range(MESSAGES_PER_SECOND):
            tick = json.dumps(fake_tick(next(symbols))).encode("utf-8")
            producer.produce(TOPIC, value=tick, partition=next(partitions))
        producer.poll(0)
        time.sleep(max(0, 1 - (time.time() - start)))


if __name__ == "__main__":
    main()
