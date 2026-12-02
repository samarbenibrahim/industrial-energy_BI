"""Étape 2 : PostgreSQL -> stockage objet S3 (zone Raw du data lake), 1 ligne JSON par événement.

- kafka_to_s3()    : VRAI chemin CDC. Debezium a mis chaque INSERT/UPDATE/DELETE de PostgreSQL dans Kafka ;
                     on lit Kafka et on écrit les événements dans S3 (MinIO en local, AWS S3 en production).
- postgres_to_s3() : REPLI quand Kafka/Debezium ne tournent pas (pas de Docker). Exporte les lignes modifiées
                     depuis une date, au même format JSON. Ce n'est PAS du CDC : les suppressions ne sont pas vues.

Usage : python -m pipeline.to_s3      (lance kafka_to_s3, s'arrête quand Kafka n'a plus rien à lire)
"""
import gzip
from datetime import datetime, timezone

import boto3
import psycopg2

from pipeline.config import KAFKA_SERVERS, LAKE_DIR, POSTGRES_DSN, S3_BUCKET, S3_ENDPOINT, TABLES


def put_object(table, name, lines):
    """Écrit des lignes JSON (gzip) sous raw/<table>/ingest_date=<jour>/<name>.jsonl.gz."""
    key = f"raw/{table}/ingest_date={datetime.now(timezone.utc).date()}/{name}.jsonl.gz"
    data = gzip.compress(("\n".join(lines) + "\n").encode("utf-8"))
    if S3_ENDPOINT:                                   # vrai S3 / MinIO (identifiants AWS_* dans .env)
        boto3.client("s3", endpoint_url=S3_ENDPOINT).put_object(Bucket=S3_BUCKET, Key=key, Body=data)
    else:                                             # local : même arborescence dans data/lake/<bucket>/
        path = LAKE_DIR / S3_BUCKET / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)


def kafka_to_s3(batch=5000, idle_seconds=30):
    """Lit les topics Debezium energy.public.<table> et les archive dans S3."""
    from kafka import KafkaConsumer
    consumer = KafkaConsumer(bootstrap_servers=KAFKA_SERVERS, group_id="energy-s3-sink",
                             enable_auto_commit=False, auto_offset_reset="earliest")
    consumer.subscribe(pattern=r"^energy\.public\..*")
    while polled := consumer.poll(timeout_ms=idle_seconds * 1000, max_records=batch):
        for tp, messages in polled.items():
            lines = [m.value.decode("utf-8") for m in messages if m.value]    # ignore les messages vides
            if lines:                                                          # nom unique = topic+partition+offset
                put_object(tp.topic.split(".")[-1], f"{tp.topic}+{tp.partition}+{messages[0].offset}", lines)
        consumer.commit()        # on valide la lecture APRÈS l'écriture dans S3 : aucun événement perdu
    consumer.close()


def postgres_to_s3(since, dsn=POSTGRES_DSN, batch=100_000):
    """Repli local : exporte les lignes modifiées après `since`, avec les champs qu'ajoute Debezium."""
    conn = psycopg2.connect(dsn)
    with conn:
        conn.cursor().execute("SET TIME ZONE 0")     # dates JSON en UTC (+00:00), comme Debezium
        for table in TABLES:
            cur = conn.cursor(name=f"export_{table}")                # curseur côté serveur : lecture par lots
            cur.execute(f"""SELECT (to_jsonb(t) || jsonb_build_object('__op', 'r', '__deleted', 'false',
                                   '__source_ts_ms', (extract(epoch FROM t.updated_at) * 1000)::bigint))::text
                            FROM {table} t WHERE updated_at > %s""", (since,))
            part = 0
            while rows := cur.fetchmany(batch):
                put_object(table, f"postgres_fallback+{since:%Y%m%dT%H%M%S%f}+{part}", [r[0] for r in rows])
                part += 1
            cur.close()
    conn.close()


if __name__ == "__main__":
    kafka_to_s3()
