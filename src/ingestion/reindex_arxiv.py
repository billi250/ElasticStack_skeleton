"""
SciPulse — Réindexation ArXiv : de arxiv-papers-raw vers arxiv-papers
Transforme les documents pendant la copie (parsing des auteurs, etc.)

Usage :
    python src/ingestion/reindex_arxiv.py
"""

import re
import sys
import time

from elasticsearch import Elasticsearch, helpers

ES_HOST = "http://localhost:9200"
SOURCE_INDEX = "arxiv-papers-raw"
DEST_INDEX = "arxiv-papers"
BATCH_SIZE = 500


def parse_authors(authors_str: str) -> tuple[list[dict], str]:
    """
    Transforme une chaîne d'auteurs en liste d'objets.
    Heuristique simple pour le TP.
    """
    if not authors_str:
        return [], ""

    # Séparation simple sur " and " ou ",".
    # Ce n'est pas parfait, mais suffisant pour le TP.
    parts = re.split(r"\s+and\s+|,\s*", authors_str)
    authors = []

    for part in parts:
        name = part.strip()
        if name:
            authors.append({"name": name, "affiliation": ""})

    return authors, authors_str.strip()


def transform_for_reindex(hit: dict) -> dict:
    """
    Transforme un document source en document destination.
    """
    src = hit["_source"].copy()

    authors_structured, authors_flat = parse_authors(src.get("authors", ""))

    doc = src.copy()
    doc["authors"] = authors_structured
    doc["authors_flat"] = authors_flat

    return doc


def scroll_source(es: Elasticsearch) -> int:
    return es.count(index=SOURCE_INDEX)["count"]


def generate_actions(es: Elasticsearch):
    """
    Lit tout l'index source et génère les actions bulk pour l'index destination.
    """
    for hit in helpers.scan(es, index=SOURCE_INDEX, query={"query": {"match_all": {}}}):
        doc = transform_for_reindex(hit)

        arxiv_id = doc.get("arxiv_id")
        if not arxiv_id:
            continue

        yield {
            "_index": DEST_INDEX,
            "_id": arxiv_id,
            "_source": doc,
        }


def main():
    print()
    print("╔══════════════════════════════════════════════════════════╗")
    print("║  SciPulse — Réindexation ArXiv (mapping optimisé)       ║")
    print("╚══════════════════════════════════════════════════════════╝")
    print()

    es = Elasticsearch(ES_HOST)

    try:
        es.info()
        print(" Connecté à Elasticsearch")
    except Exception as e:
        print(f" Connexion impossible : {e}")
        sys.exit(1)

    if not es.indices.exists(index=SOURCE_INDEX):
        print(f" Index source introuvable : {SOURCE_INDEX}")
        sys.exit(1)

    if not es.indices.exists(index=DEST_INDEX):
        print(f" Index destination introuvable : {DEST_INDEX}")
        print("   Lance d'abord : python src\\utils\\mappings.py")
        sys.exit(1)

    source_count = scroll_source(es)
    print(f" Source : '{SOURCE_INDEX}' — {source_count:,} documents")
    print(f" Dest.  : '{DEST_INDEX}'")

    dest_count = es.count(index=DEST_INDEX)["count"]
    if dest_count > 0:
        print(f" L'index destination contient déjà {dest_count:,} documents. Suppression...")
        es.indices.delete(index=DEST_INDEX)
        print(" Index destination supprimé")
        print(" Recréation de l'index destination nécessaire depuis mappings.py")
        print("   Relance : python src\\utils\\mappings.py")
        sys.exit(1)

    print("\n Réindexation en cours...\n")

    start_time = time.time()
    success = 0
    errors = 0

    for ok, result in helpers.streaming_bulk(
        es,
        generate_actions(es),
        chunk_size=BATCH_SIZE,
        raise_on_error=False,
    ):
        if ok:
            success += 1
        else:
            errors += 1
            if errors <= 3:
                print(f"    {result}")

        total = success + errors
        if total % 10_000 == 0:
            elapsed = time.time() - start_time
            rate = total / elapsed if elapsed > 0 else 0
            pct = total / source_count * 100 if source_count > 0 else 0
            print(f"   {pct:5.1f}%  {total:>7,} / {source_count:,}  ({rate:,.0f} docs/sec)")

    elapsed = time.time() - start_time
    es.indices.refresh(index=DEST_INDEX)
    final_count = es.count(index=DEST_INDEX)["count"]

    print(f"\n{'═' * 50}")
    print(f"   Réindexés  : {success:>10,}")
    print(f"   Erreurs    : {errors:>10,}")
    print(f"    Durée      : {elapsed:>10.1f} sec")
    print(f"   Vérification : {final_count:,} documents dans '{DEST_INDEX}'")
    print(f"{'═' * 50}")


if __name__ == "__main__":
    main()