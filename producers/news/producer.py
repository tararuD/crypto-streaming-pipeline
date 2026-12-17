"""Read crypto news feeds and send every new article to Kafka."""

import asyncio
import hashlib
import json
import os
import sqlite3
import time
from datetime import datetime, timezone

import feedparser
import httpx
import yaml
from confluent_kafka import Producer
from dateutil import parser as date_parser
from tenacity import retry, stop_after_attempt, wait_exponential

KAFKA_SERVERS = os.environ["KAFKA_SERVERS"]
TOPIC = os.getenv("TOPIC", "events_raw")
FEEDS_FILE = os.getenv("FEEDS_FILE", "feeds.yaml")
STATE_DB = os.getenv("STATE_DB", "/state/seen.db")
INTERVAL_SECONDS = int(os.getenv("INTERVAL_SECONDS", "30"))

HEADERS = {
    "User-Agent": "crypto-streaming-pipeline/1.0",
    "Accept": "application/rss+xml, application/xml;q=0.9, */*;q=0.7",
}


def open_state() -> sqlite3.Connection:
    """The articles already sent are kept on disk, to survive a restart."""
    state = sqlite3.connect(STATE_DB)
    state.execute("CREATE TABLE IF NOT EXISTS seen (k TEXT PRIMARY KEY, first_seen INTEGER)")
    return state


def is_new(state: sqlite3.Connection, key: str) -> bool:
    """Remember the article, and say if it was unknown."""
    digest = hashlib.sha1(key.encode("utf-8")).hexdigest()
    with state:
        added = state.execute(
            "INSERT OR IGNORE INTO seen (k, first_seen) VALUES (?, ?)",
            (digest, int(time.time())),
        )
    return added.rowcount == 1


def article_key(entry) -> str:
    for field in ("id", "link"):
        if entry.get(field):
            return entry[field]
    return hashlib.sha1((entry.get("title") or "").encode("utf-8")).hexdigest()


def article_time(entry) -> str:
    """Publication date in UTC, or now if the feed gives none."""
    try:
        date = date_parser.parse(entry.get("published") or entry.get("updated"))
    except (TypeError, ValueError, OverflowError):
        date = datetime.now(timezone.utc)
    return date.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def to_message(entry, feed_name: str) -> dict:
    payload = {
        "feed": feed_name,
        "title": (entry.get("title") or "").strip(),
        "url": (entry.get("link") or "").strip(),
        "summary": (entry.get("summary") or "").strip(),
    }
    return {
        "key": article_key(entry),
        "event_time": article_time(entry),
        "feed": feed_name,
        "payload": json.dumps(payload, ensure_ascii=False),
    }


@retry(stop=stop_after_attempt(3), wait=wait_exponential(min=1, max=10), reraise=True)
async def fetch(client: httpx.AsyncClient, url: str) -> bytes:
    response = await client.get(url, timeout=20)
    response.raise_for_status()
    return response.content


async def fetch_all(feeds: list[dict]) -> list[bytes | BaseException]:
    """Download all the feeds at once. A broken feed does not stop the others."""
    async with httpx.AsyncClient(headers=HEADERS, follow_redirects=True) as client:
        return await asyncio.gather(
            *(fetch(client, feed["url"]) for feed in feeds), return_exceptions=True
        )


def send(producer: Producer, message: dict) -> None:
    key = message["key"].encode("utf-8")
    value = json.dumps(message, ensure_ascii=False).encode("utf-8")
    try:
        producer.produce(TOPIC, key=key, value=value)
    except BufferError:
        producer.poll(1)   # the local queue is full, let it empty a bit
        producer.produce(TOPIC, key=key, value=value)


def run_once(producer: Producer, state: sqlite3.Connection, feeds: list[dict]) -> int:
    """Send the new articles of every feed, return how many there were."""
    sent = 0
    for feed, content in zip(feeds, asyncio.run(fetch_all(feeds))):
        if isinstance(content, BaseException):
            print(f"{feed['name']} failed: {content!r}")
            continue
        for entry in feedparser.parse(content).entries:
            message = to_message(entry, feed["name"])
            if is_new(state, message["key"]):
                send(producer, message)
                sent += 1
    producer.flush(15)
    return sent


def main() -> None:
    with open(FEEDS_FILE, encoding="utf-8") as file:
        feeds = yaml.safe_load(file)["feeds"]

    state = open_state()
    producer = Producer({
        "bootstrap.servers": KAFKA_SERVERS,
        "enable.idempotence": True,
        "acks": "all",
        "compression.type": "zstd",
        "linger.ms": 50,
    })

    while True:
        print(f"{run_once(producer, state, feeds)} new articles sent to {TOPIC}")
        time.sleep(INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
