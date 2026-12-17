"""Read prices from the Binance API every 5 seconds and send them to Kafka."""

import json
import os
import time

import requests
from kafka import KafkaProducer

KAFKA_SERVERS = os.environ["KAFKA_SERVERS"].split(",")
TOPIC = os.getenv("TOPIC", "binance_ticker")
URL = "https://api.binance.com/api/v3/ticker/24hr"
PAIR_COUNT = 20
INTERVAL_SECONDS = 5


def fetch_prices() -> list[dict]:
    try:
        response = requests.get(URL, timeout=10)
        response.raise_for_status()
        return response.json()[:PAIR_COUNT]
    except requests.RequestException as error:
        print(f"Binance did not answer: {error}")
        return []


def to_message(ticker: dict) -> dict:
    """Keep what the Spark jobs need. The volume covers the last 24 hours."""
    return {
        "symbol": ticker["symbol"],
        "price": float(ticker["lastPrice"]),
        "volume": float(ticker["quoteVolume"]),
        "highPrice": float(ticker["highPrice"]),
        "lowPrice": float(ticker["lowPrice"]),
        "priceChangePercent": float(ticker["priceChangePercent"]),
        "eventTime": int(time.time() * 1000),
    }


def main() -> None:
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_SERVERS,
        value_serializer=lambda message: json.dumps(message).encode("utf-8"),
        linger_ms=50,
    )

    while True:
        prices = fetch_prices()
        for ticker in prices:
            producer.send(TOPIC, to_message(ticker))
        producer.flush()
        print(f"{len(prices)} prices sent to {TOPIC}")
        time.sleep(INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
