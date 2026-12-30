import asyncio
import html
import json
import socket
import re
from collections import deque
from datetime import datetime, timezone
from html.parser import HTMLParser
import aiohttp
import websockets
from confluent_kafka import Producer

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "social-posts"
USER_AGENT = "StudentBigDataTrendProject/1.0 (university coursework)"

BLUESKY_BASE_URI = (
    "wss://jetstream.us-east.bsky.network"
    "/xrpc/network.bsky.jetstream.subscribeEvents"
    "?collections=app.bsky.feed.post&kinds=commit"
)
BLUESKY_COMMIT_TYPE = "network.bsky.jetstream.subscribeEvents#commit"

# Change to another public Mastodon instance if desired (e.g. mstdn.social)
MASTODON_PUBLIC_URL = "https://mastodon.social/api/v1/trends/statuses"
MASTODON_POLL_SECONDS = 60

HN_SEARCH_URL = "https://hn.algolia.com/api/v1/search_by_date"
HN_POLL_SECONDS = 20

HASHTAG_RE = re.compile(r"#([A-Za-z0-9_]+)")


class HTMLStripper(HTMLParser):
    """Converts Mastodon HTML post bodies into clean plain text."""

    def __init__(self):
        super().__init__()
        self._parts = []

    def handle_data(self, data):
        self._parts.append(data)

    def handle_starttag(self, tag, attrs):
        if tag in ("br", "p"):
            self._parts.append(" ")

    def get_text(self):
        return re.sub(r"\s+", " ", html.unescape("".join(self._parts))).strip()


def strip_html(raw_html):
    if not raw_html:
        return ""
    stripper = HTMLStripper()
    stripper.feed(raw_html)
    return stripper.get_text()


def extract_hashtags(text):
    return sorted({tag.lower() for tag in HASHTAG_RE.findall(text or "")})


def utc_now_iso():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


class BoundedSeenSet:
    """Tracks recent IDs to prevent duplicates without leaking RAM."""

    def __init__(self, maxlen=5000):
        self._set = set()
        self._order = deque()
        self._maxlen = maxlen

    def add_if_new(self, item_id):
        if item_id in self._set:
            return False
        self._set.add(item_id)
        self._order.append(item_id)
        if len(self._order) > self._maxlen:
            old = self._order.popleft()
            self._set.discard(old)
        return True


def on_delivery(err, msg):
    if err is not None:
        print(f"[Kafka] Delivery failed: {err}")


def send_event(producer, counts, event):
    platform = event["platform"]
    key = f"{platform}:{event['post_id']}".encode("utf-8")
    payload = json.dumps(event, ensure_ascii=False).encode("utf-8")

    try:
        producer.produce(topic=TOPIC, key=key, value=payload, callback=on_delivery)
    except BufferError:
        producer.poll(0.2)
        producer.produce(topic=TOPIC, key=key, value=payload, callback=on_delivery)

    producer.poll(0)
    counts[platform] += 1
    total = sum(counts.values())
    if total % 25 == 0:
        print(
            f"[Stats] total={total} | "
            f"bluesky={counts['bluesky']} "
            f"mastodon={counts['mastodon']} "
            f"hackernews={counts['hackernews']}"
        )


async def collect_bluesky(producer, counts):
    last_seq = None
    while True:
        uri = f"{BLUESKY_BASE_URI}&cursor={last_seq}" if last_seq is not None else BLUESKY_BASE_URI
        try:
            async with websockets.connect(
                uri,
                subprotocols=["xrpc.v1.json"],
                family=socket.AF_INET,  # force IPv4 (matches curl -4)
                open_timeout=30,        # longer than the 10s default handshake timeout
                compression=None,       # disable permessage-deflate
                proxy=None,             # ignore system proxy vars (websockets 15+)
            ) as ws:
                print("[Bluesky] Connected to Jetstream v2")
                async for frame in ws:
                    event = json.loads(frame).get("payload") or {}
                    if "seq" in event:
                        last_seq = event["seq"]

                    # Skip non-commit advisories and delete/update events (deletes lack record)
                    if event.get("$type") != BLUESKY_COMMIT_TYPE:
                        continue
                    if event.get("operation") != "create":
                        continue

                    record = event.get("record") or {}
                    text = (record.get("text") or "").strip()
                    if not text:
                        continue

                    did = event["did"]
                    rkey = event["rkey"]
                    send_event(
                        producer,
                        counts,
                        {
                            "platform": "bluesky",
                            "post_id": f"{did}/{rkey}",
                            "author": did,
                            "text": text,
                            "hashtags": extract_hashtags(text),
                            "langs": record.get("langs") or [],
                            "url": f"https://bsky.app/profile/{did}/post/{rkey}",
                            # Live creation commits do not yet carry likes/reposts
                            "engagement": 0,
                            "created_at": record.get("createdAt") or event.get("time") or utc_now_iso(),
                            "ingested_at": utc_now_iso(),
                        },
                    )
        except (websockets.ConnectionClosed, OSError, asyncio.TimeoutError) as exc:
            print(f"[Bluesky] Reconnecting in 5s ({exc})")
            await asyncio.sleep(5)


async def collect_mastodon(session, producer, counts):
    seen = BoundedSeenSet(maxlen=3000)
    print(f"[Mastodon] Polling {MASTODON_PUBLIC_URL} every {MASTODON_POLL_SECONDS}s")

    while True:
        params = {"limit": 20}

        try:
            async with session.get(MASTODON_PUBLIC_URL, params=params) as resp:
                if resp.status >= 400:
                    body = await resp.text()
                    print(f"[Mastodon] HTTP {resp.status}: {body[:200]}")
                    await asyncio.sleep(60)
                    continue
                statuses = await resp.json()

            for s in reversed(statuses):
                status_id = str(s.get("id", ""))
                if not status_id or not seen.add_if_new(status_id):
                    continue

                text = strip_html(s.get("content", ""))
                api_tags = {t["name"].lower() for t in (s.get("tags") or []) if t.get("name")}
                hashtags = sorted(api_tags | set(extract_hashtags(text)))
                lang = s.get("language")
                engagement = (
                    (s.get("favourites_count") or 0)
                    + (s.get("reblogs_count") or 0)
                    + (s.get("replies_count") or 0)
                )

                send_event(
                    producer,
                    counts,
                    {
                        "platform": "mastodon",
                        "post_id": status_id,
                        "author": (s.get("account") or {}).get("acct", ""),
                        "text": text,
                        "hashtags": hashtags,
                        "langs": [lang] if lang else [],
                        "url": s.get("url") or "",
                        "engagement": engagement,
                        "created_at": s.get("created_at"),
                        "ingested_at": utc_now_iso(),
                    },
                )
            producer.flush(2)
        except (aiohttp.ClientError, asyncio.TimeoutError, KeyError) as exc:
            print(f"[Mastodon] Poll error: {exc}")

        await asyncio.sleep(MASTODON_POLL_SECONDS)


async def collect_hackernews(session, producer, counts):
    seen = BoundedSeenSet(maxlen=3000)
    print(f"[HackerNews] Polling Algolia API every {HN_POLL_SECONDS}s")

    while True:
        params = {"tags": "story", "hitsPerPage": 20}
        try:
            async with session.get(HN_SEARCH_URL, params=params) as resp:
                resp.raise_for_status()
                data = await resp.json()

            hits = data.get("hits") or []
            for hit in reversed(hits):
                obj_id = str(hit.get("objectID", ""))
                if not obj_id or not seen.add_if_new(obj_id):
                    continue

                title = (hit.get("title") or "").strip()
                if not title:
                    continue

                engagement = (hit.get("points") or 0) + (hit.get("num_comments") or 0)
                send_event(
                    producer,
                    counts,
                    {
                        "platform": "hackernews",
                        "post_id": obj_id,
                        "author": hit.get("author") or "",
                        "text": title,
                        "hashtags": extract_hashtags(title),
                        "langs": [],
                        "url": hit.get("url") or f"https://news.ycombinator.com/item?id={obj_id}",
                        "engagement": engagement,
                        "created_at": hit.get("created_at"),
                        "ingested_at": utc_now_iso(),
                    },
                )
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            print(f"[HackerNews] Poll error: {exc}")

        await asyncio.sleep(HN_POLL_SECONDS)


async def main():
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})
    counts = {"bluesky": 0, "mastodon": 0, "hackernews": 0}
    timeout = aiohttp.ClientTimeout(total=15)
    headers = {"User-Agent": USER_AGENT}

    try:
        async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
            await asyncio.gather(
                collect_bluesky(producer, counts),
                collect_mastodon(session, producer, counts),
                collect_hackernews(session, producer, counts),
            )
    finally:
        print("\nFlushing remaining messages to Kafka...")
        producer.flush(10)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Stopped.")
