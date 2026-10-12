#!/usr/bin/env python3
"""
Hacker News Top Stories Intelligence Listener.
Polls the official Firebase Hacker News API for top trending technology stories
and emits filtered events to the Event Engine.
"""

import argparse
import json
import logging
import os
import sys
import time
import urllib.request
import urllib.error

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [HN-Listener] %(message)s",
)
logger = logging.getLogger("hn_listener")

DEFAULT_ENGINE_URL = os.getenv("ENGINE_URL", "http://localhost:8080")
HN_TOP_URL = "https://hacker-news.firebaseio.com/v0/topstories.json"
HN_ITEM_URL = "https://hacker-news.firebaseio.com/v0/item/{}.json"


class HackerNewsListener:
    def __init__(self, engine_url: str = DEFAULT_ENGINE_URL, min_score: int = 50):
        self.engine_url = engine_url.rstrip("/")
        self.min_score = min_score
        self.seen_ids = set()

    def fetch_top_stories(self, limit: int = 15):
        """Fetches top Hacker News stories and filters by score threshold."""
        try:
            req = urllib.request.Request(HN_TOP_URL, headers={"User-Agent": "MorningWireEngine/1.0"})
            with urllib.request.urlopen(req, timeout=10) as resp:
                story_ids = json.loads(resp.read().decode("utf-8"))[:limit]
        except Exception as e:
            logger.error("Failed to fetch HN top stories: %s", e)
            return []

        qualified = []
        for sid in story_ids:
            if sid in self.seen_ids:
                continue

            try:
                item_req = urllib.request.Request(HN_ITEM_URL.format(sid), headers={"User-Agent": "MorningWireEngine/1.0"})
                with urllib.request.urlopen(item_req, timeout=5) as item_resp:
                    item = json.loads(item_resp.read().decode("utf-8"))
                    if not item or item.get("type") != "story":
                        continue

                    score = item.get("score", 0)
                    if score >= self.min_score:
                        qualified.append(item)
                        self.seen_ids.add(sid)
            except Exception as e:
                logger.debug("Error fetching HN item %s: %s", sid, e)

        return qualified

    def emit_event(self, item: dict) -> bool:
        """Emits story event to the Event Engine."""
        sid = item.get("id")
        title = item.get("title", "Untitled")
        url = item.get("url", f"https://news.ycombinator.com/item?id={sid}")
        score = item.get("score", 0)
        comments = item.get("descendants", 0)

        payload = (
            f"Hacker News Discussion HN#{sid}. Title: {title}. URL: {url}. "
            f"Community score: {score} points, {comments} comments."
        )

        event_payload = {
            "payload": payload,
            "metadata": {
                "workflow_id": "hacker_news",
                "hn_id": sid,
                "title": title,
                "url": url,
                "score": score,
                "comments": comments,
            },
        }

        url_endpoint = f"{self.engine_url}/events"
        data_bytes = json.dumps(event_payload).encode("utf-8")
        req = urllib.request.Request(
            url_endpoint,
            data=data_bytes,
            headers={"Content-Type": "application/json"},
            method="POST",
        )

        try:
            with urllib.request.urlopen(req, timeout=8) as resp:
                if resp.status in (200, 201, 202):
                    logger.info("Emitted HN story #%s: %s (%d pts)", sid, title[:50], score)
                    return True
        except Exception as e:
            logger.error("Failed to emit HN story #%s: %s", sid, e)

        return False

    def run_once(self) -> int:
        stories = self.fetch_top_stories()
        count = sum(1 for s in stories if self.emit_event(s))
        return count

    def run_loop(self, interval_seconds: int = 120):
        logger.info("Starting Hacker News listener loop (interval: %ds, min_score: %d)", interval_seconds, self.min_score)
        while True:
            try:
                c = self.run_once()
                if c > 0:
                    logger.info("Cycle finished: %d HN stories emitted", c)
            except Exception as e:
                logger.error("Error in HN loop: %s", e)
            time.sleep(interval_seconds)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Hacker News Top Stories Listener")
    parser.add_argument("--engine-url", default=DEFAULT_ENGINE_URL)
    parser.add_argument("--min-score", type=int, default=50)
    parser.add_argument("--interval", type=int, default=120)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()

    listener = HackerNewsListener(engine_url=args.engine_url, min_score=args.min_score)
    if args.once:
        print(f"Emitted {listener.run_once()} stories")
    else:
        listener.run_loop(args.interval)
