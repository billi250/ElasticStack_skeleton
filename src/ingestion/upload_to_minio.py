"""
SciPulse — Upload des données ArXiv vers MinIO
Découpe le dump JSON en chunks et les dépose dans le bucket arxiv-raw.
"""

import json
import os

import boto3
from botocore.client import Config

# ── Configuration MinIO ─────────────────────────────────────────────

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_ACCESS   = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET   = os.getenv("MINIO_SECRET_KEY", "minioadmin")
BUCKET         = "arxiv-raw"

# ── Connexion ────────────────────────────────────────────────────────

# Création du client S3
# s3 = ...

def upload_file(local_path: str, object_name: str | None = None):
    """Upload un fichier vers MinIO."""
    pass

def split_and_upload(
    source_file: str,
    chunk_size: int = 10_000,
    prefix: str = "chunks/",
):
    """
    Découpe un fichier JSON lines en chunks et les upload vers MinIO.
    Chaque chunk contient `chunk_size` articles.
    """
    pass

def _upload_chunk(lines: list[str], object_name: str):
    """Upload un chunk en mémoire vers MinIO."""
    pass

if __name__ == "__main__":
    import sys

    # Amélioration pour une application réelle :
    # Utiliser le module `argparse`
    source = sys.argv[1] if len(sys.argv) > 1 else r"C:\Users\lenovo\OneDrive\Bureau\dataOPS\ElasticStack_skeleton\data\arxiv-raw\arxiv\arxiv-cs-subset-100k.json"

    # 1) Traiter l'erreur si la source n'existe pas

    # 2) Afficher les information de chargement dans le bucket S3
    # -> Amélioration de bonne pratique : enregistrer l'nformation dans un fichier le log

    # 3) Upload du fichier complet

    # 4) Découpage en chunks de 10 000 articles