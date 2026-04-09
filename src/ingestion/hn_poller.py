"""
SciPulse — Poller Hacker News
Récupère les dernières stories HN, les transforme et les indexe dans Elasticsearch.

Usage :
    python src/ingestion/hn_poller.py
    python src/ingestion/hn_poller.py --continuous --interval 30
"""

import argparse
import re
import sys
import time
from datetime import datetime, timezone

import requests
from elasticsearch import Elasticsearch, helpers

ES_HOST = "http://localhost:9200"
HN_INDEX = "hn-items"
ARXIV_LINKS_INDEX = "arxiv-hn-links"
HN_BASE = "https://hacker-news.firebaseio.com/v0"

BATCH_SIZE = 50
ARXIV_URL_PATTERN = re.compile(r"arxiv\.org/(?:abs|pdf)/(\d{4}\.\d{4,5}(?:v\d+)?)", re.IGNORECASE)


def log(msg: str):
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"{now} [INFO] {msg}")


def get_es() -> Elasticsearch:
    return Elasticsearch(ES_HOST, request_timeout=30)


def fetch_json(url: str):
    resp = requests.get(url, timeout=20)
    resp.raise_for_status()
    return resp.json()


def fetch_new_story_ids() -> list[int]:
    return fetch_json(f"{HN_BASE}/newstories.json")


def fetch_item(item_id: int) -> dict | None:
    return fetch_json(f"{HN_BASE}/item/{item_id}.json")


def extract_arxiv_id(url: str | None) -> str | None:
    if not url:
        return None
    match = ARXIV_URL_PATTERN.search(url)
    if not match:
        return None
    arxiv_id = match.group(1)
    # enlève éventuellement le suffixe de version pour matcher plus facilement ArXiv
    return arxiv_id.split("v")[0]


def item_exists(es: Elasticsearch, item_id: int) -> bool:
    return es.exists(index=HN_INDEX, id=str(item_id))


def prepare_hn_doc(item: dict) -> dict:
    doc = {
        "id": str(item.get("id", "")),
        "type": item.get("type", ""),
        "title": item.get("title", ""),
        "by": item.get("by", ""),
        "text": item.get("text", ""),
        "url": item.get("url", ""),
        "score": int(item.get("score", 0) or 0),
        "descendants": int(item.get("descendants", 0) or 0),
        "time": int(item.get("time", 0) or 0),
    }

    arxiv_id = extract_arxiv_id(doc.get("url"))
    if arxiv_id:
        doc["arxiv_id_linked"] = arxiv_id

    if item.get("type") == "comment" and item.get("parent"):
        doc["relation"] = {"name": "comment", "parent": str(item["parent"])}
    else:
        doc["relation"] = {"name": "story"}

    return doc


def prepare_link_doc(item: dict, arxiv_id: str) -> dict:
    return {
        "arxiv_id": arxiv_id,
        "hn_id": str(item.get("id", "")),
        "score": int(item.get("score", 0) or 0),
        "time": datetime.fromtimestamp(int(item.get("time", 0) or 0), tz=timezone.utc).isoformat(),
        "title": item.get("title", ""),
    }


def run_one_cycle(es: Elasticsearch):
    story_ids = fetch_new_story_ids()
    log(f" {len(story_ids)} story IDs récupérés depuis l'API HN")

    new_ids = [sid for sid in story_ids if not item_exists(es, sid)]
    log(f"  → {len(new_ids)} nouveaux items à indexer")

    actions = []
    link_actions = []
    total_indexed = 0

    for sid in new_ids:
        item = fetch_item(sid)
        if not item:
            continue

        doc = prepare_hn_doc(item)

        actions.append({
            "_index": HN_INDEX,
            "_id": str(item["id"]),
            "_source": doc,
        })

        arxiv_id = doc.get("arxiv_id_linked")
        if arxiv_id:
            link_actions.append({
                "_index": ARXIV_LINKS_INDEX,
                "_id": f"{arxiv_id}-{item['id']}",
                "_source": prepare_link_doc(item, arxiv_id),
            })

        if len(actions) >= BATCH_SIZE:
            helpers.bulk(es, actions, raise_on_error=False)
            total_indexed += len(actions)
            log(f"   Batch: {len(actions)} documents indexés")
            actions = []

        if len(link_actions) >= BATCH_SIZE:
            helpers.bulk(es, link_actions, raise_on_error=False)
            link_actions = []

    if actions:
        helpers.bulk(es, actions, raise_on_error=False)
        total_indexed += len(actions)
        log(f"   Batch final: {len(actions)} documents indexés")

    if link_actions:
        helpers.bulk(es, link_actions, raise_on_error=False)

    if total_indexed > 0:
        es.indices.refresh(index=HN_INDEX)
        es.indices.refresh(index=ARXIV_LINKS_INDEX)

    log(f"Cycle terminé — {total_indexed} documents indexés au total.")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--continuous", action="store_true", help="Boucle continue")
    parser.add_argument("--interval", type=int, default=60, help="Intervalle en secondes")
    args = parser.parse_args()

    es = get_es()

    try:
        info = es.info()
        cluster_name = info.get("cluster_name", "unknown")
        log(f"Connexion ES: {cluster_name}")
    except Exception as e:
        print(f" Connexion Elasticsearch impossible : {e}")
        sys.exit(1)

    try:
        if args.continuous:
            while True:
                run_one_cycle(es)
                log(f"⏳ Attente {args.interval}s avant le prochain cycle...")
                time.sleep(args.interval)
        else:
            run_one_cycle(es)
    except KeyboardInterrupt:
        print("\nArrêt demandé par l'utilisateur.")


if __name__ == "__main__":
    main()