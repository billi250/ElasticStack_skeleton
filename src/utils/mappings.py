from elasticsearch import Elasticsearch

ES_HOST = "http://localhost:9200"


ARXIV_SETTINGS = {
    "settings": {
        "number_of_shards": 1,
        "number_of_replicas": 0,
        "analysis": {
            "filter": {
                "english_stemmer": {
                    "type": "stemmer",
                    "language": "english"
                },
                "english_stop": {
                    "type": "stop",
                    "stopwords": "_english_"
                },
                "scientific_synonyms": {
                    "type": "synonym",
                    "synonyms": [
                        "cnn, convolutional neural network",
                        "rnn, recurrent neural network",
                        "llm, large language model",
                        "rl, reinforcement learning",
                        "nlp, natural language processing",
                        "bert, bidirectional encoder representations from transformers",
                        "gpt, generative pretrained transformer"
                    ]
                }
            },
            "analyzer": {
                "scientific_english": {
                    "type": "custom",
                    "tokenizer": "standard",
                    "filter": [
                        "lowercase",
                        "english_stop",
                        "scientific_synonyms",
                        "english_stemmer"
                    ]
                }
            }
        }
    },
    "mappings": {
        "properties": {
            "arxiv_id": {"type": "keyword"},
            "title": {
                "type": "text",
                "analyzer": "scientific_english",
                "fields": {
                    "keyword": {"type": "keyword"},
                    "suggest": {"type": "completion", "analyzer": "simple"}
                }
            },
            "abstract": {
                "type": "text",
                "analyzer": "scientific_english",
                "term_vector": "with_positions_offsets"
            },
            "authors": {
                "type": "nested",
                "properties": {
                    "name": {
                        "type": "text",
                        "fields": {
                            "keyword": {"type": "keyword"}
                        }
                    },
                    "affiliation": {
                        "type": "text",
                        "fields": {
                            "keyword": {"type": "keyword"}
                        }
                    }
                }
            },
            "authors_flat": {
                "type": "text",
                "fields": {
                    "keyword": {"type": "keyword"}
                }
            },
            "categories": {"type": "keyword"},
            "primary_category": {"type": "keyword"},
            "date_published": {"type": "date"},
            "date_updated": {"type": "date"},
            "doi": {"type": "keyword"},
            "keywords": {"type": "keyword"},
            "hn_score": {"type": "integer"},
            "hn_comments_count": {"type": "integer"},
            "hn_item_ids": {"type": "keyword"}
        }
    }
}


HN_SETTINGS = {
    "settings": {
        "number_of_shards": 1,
        "number_of_replicas": 0
    },
    "mappings": {
        "properties": {
            "id": {"type": "keyword"},
            "type": {"type": "keyword"},
            "title": {
                "type": "text",
                "fields": {
                    "keyword": {"type": "keyword"}
                }
            },
            "by": {"type": "keyword"},
            "text": {"type": "text"},
            "url": {"type": "keyword"},
            "score": {"type": "integer"},
            "descendants": {"type": "integer"},
            "time": {"type": "date", "format": "epoch_second"},
            "arxiv_id_linked": {"type": "keyword"},
            "relation": {
                "type": "join",
                "relations": {
                    "story": "comment"
                }
            }
        }
    }
}


ARXIV_HN_LINKS_SETTINGS = {
    "settings": {
        "number_of_shards": 1,
        "number_of_replicas": 0
    },
    "mappings": {
        "properties": {
            "arxiv_id": {"type": "keyword"},
            "hn_id": {"type": "keyword"},
            "score": {"type": "integer"},
            "time": {"type": "date"},
            "title": {"type": "text"}
        }
    }
}


def create_index(es: Elasticsearch, index_name: str, body: dict):
    if es.indices.exists(index=index_name):
        print(f"   Index '{index_name}' existe déjà.")
    else:
        es.indices.create(index=index_name, body=body)
        print(f"   Index '{index_name}' créé.")


def main():
    es = Elasticsearch(ES_HOST)

    try:
        es.info()
    except Exception as e:
        print(f" Connexion Elasticsearch impossible : {e}")
        return

    create_index(es, "arxiv-papers", ARXIV_SETTINGS)
    create_index(es, "hn-items", HN_SETTINGS)
    create_index(es, "arxiv-hn-links", ARXIV_HN_LINKS_SETTINGS)

    print("\nMappings déployés avec succès.")


if __name__ == "__main__":
    main()