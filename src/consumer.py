import json
import os
import time
from datetime import datetime, timezone
from typing import Any, Dict, Optional, Tuple

import pika
import psycopg2
from dotenv import load_dotenv
from kafka import KafkaConsumer

from parquet_archiver import archive_match_to_parquet

load_dotenv(override=True)


def _to_int(value: Any) -> Optional[int]:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _to_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value != 0
    if isinstance(value, str):
        return value.strip().lower() in {"true", "1", "yes", "y"}
    return False


def _parse_polled_at(value: Any) -> Optional[datetime]:
    if not value:
        return None

    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).replace(tzinfo=None)

    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return dt.astimezone(timezone.utc).replace(tzinfo=None)
    except ValueError:
        return None


def normalize_and_validate(event: Dict[str, Any]) -> Tuple[bool, str, Optional[Dict[str, Any]]]:
    match_id = str(event.get("match_id") or "").strip()
    if not match_id:
        return False, "match_id is missing", None

    over_number = _to_int(event.get("over_number"))
    if over_number is None or over_number < 0 or over_number > 19:
        return False, "over_number must be an integer in [0, 19]", None

    ball_number = _to_int(event.get("ball_number"))
    if ball_number is None or ball_number < 1 or ball_number > 9:
        return False, "ball_number must be an integer in [1, 9]", None

    runs_scored = _to_int(event.get("runs_scored"))
    if runs_scored is None or runs_scored < 0 or runs_scored > 6:
        return False, "runs_scored must be an integer in [0, 6]", None

    inning = _to_int(event.get("inning")) or 1

    batsman = str(event.get("batsman") or "").strip()
    bowler = str(event.get("bowler") or "").strip()
    if not batsman:
        return False, "batsman is missing", None
    if not bowler:
        return False, "bowler is missing", None

    normalized = {
        "match_id": match_id,
        "inning": inning,
        "over_number": over_number,
        "ball_number": ball_number,
        "batsman": batsman,
        "bowler": bowler,
        "runs_scored": runs_scored,
        "is_wicket": _to_bool(event.get("is_wicket")),
        "wicket_type": str(event.get("wicket_type") or "").strip() or None,
        "is_wide": _to_bool(event.get("is_wide")),
        "is_no_ball": _to_bool(event.get("is_no_ball")),
        "commentary": str(event.get("commentary") or "").strip(),
        "polled_at": _parse_polled_at(event.get("polled_at")),
    }

    return True, "", normalized


def insert_delivery(cursor: psycopg2.extensions.cursor, event: Dict[str, Any]) -> bool:
    cursor.execute(
        """
        INSERT INTO balls.deliveries (
            match_id,
            inning,
            over_number,
            ball_number,
            batsman,
            bowler,
            runs_scored,
            is_wicket,
            wicket_type,
            is_wide,
            is_no_ball,
            commentary,
            polled_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (match_id, inning, over_number, ball_number) DO NOTHING
        """,
        (
            event["match_id"],
            event["inning"],
            event["over_number"],
            event["ball_number"],
            event["batsman"],
            event["bowler"],
            event["runs_scored"],
            event["is_wicket"],
            event["wicket_type"],
            event["is_wide"],
            event["is_no_ball"],
            event["commentary"],
            event["polled_at"],
        ),
    )
    return cursor.rowcount == 1


def publish_failed_event(
    channel: pika.adapters.blocking_connection.BlockingChannel,
    queue_name: str,
    raw_event: Any,
    error_reason: str,
) -> None:
    payload = {
        "raw_message": raw_event,
        "error_reason": error_reason,
        "failed_at": datetime.now(timezone.utc).isoformat(),
    }

    channel.basic_publish(
        exchange="",
        routing_key=queue_name,
        body=json.dumps(payload),
        properties=pika.BasicProperties(delivery_mode=2),
    )


def create_kafka_consumer(kafka_topic: str, kafka_bootstrap: str) -> KafkaConsumer:
    return KafkaConsumer(
        kafka_topic,
        bootstrap_servers=kafka_bootstrap,
        group_id="ipl-consumer-group",
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    )


def main() -> None:
    kafka_topic = os.getenv("KAFKA_TOPIC", "ipl-balls")
    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")

    rabbit_host = os.getenv("RABBITMQ_HOST", "localhost")
    rabbit_port = int(os.getenv("RABBITMQ_PORT", "5672"))
    rabbit_user = os.getenv("RABBITMQ_USER", "admin")
    rabbit_password = os.getenv("RABBITMQ_PASSWORD", "admin123")
    rabbit_queue = os.getenv("RABBITMQ_QUEUE", "ipl-failed")

    postgres_conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5433")),
        dbname=os.getenv("POSTGRES_DB", "ipl_db"),
        user=os.getenv("POSTGRES_USER", "admin"),
        password=os.getenv("POSTGRES_PASSWORD", "admin123"),
    )
    postgres_cursor = postgres_conn.cursor()

    rabbit_credentials = pika.PlainCredentials(rabbit_user, rabbit_password)
    rabbit_connection = pika.BlockingConnection(
        pika.ConnectionParameters(host=rabbit_host, port=rabbit_port, credentials=rabbit_credentials)
    )
    rabbit_channel = rabbit_connection.channel()
    rabbit_channel.queue_declare(queue=rabbit_queue, durable=True)

    consumer = create_kafka_consumer(kafka_topic, kafka_bootstrap)

    parquet_batch_size = int(os.getenv("PARQUET_BATCH_SIZE", "50"))
    valid_since_archive = 0
    total_processed = 0

    print(f"Consumer started. Waiting for events on topic [{kafka_topic}]...")

    try:
        while True:
            try:
                polled_records = consumer.poll(timeout_ms=1000, max_records=100)
            except ValueError as exc:
                if "Invalid file descriptor" in str(exc):
                    print("[WARN] Kafka selector error encountered, recreating consumer...")
                    try:
                        consumer.close()
                    except Exception:
                        pass
                    time.sleep(2)
                    consumer = create_kafka_consumer(kafka_topic, kafka_bootstrap)
                    continue
                raise

            if not polled_records:
                continue

            for _partition, messages in polled_records.items():
                for message in messages:
                    event = message.value
                    valid, reason, normalized = normalize_and_validate(event)

                    if not valid or normalized is None:
                        publish_failed_event(rabbit_channel, rabbit_queue, event, reason)
                        total_processed += 1
                        print(f"[INVALID] routed to RabbitMQ | reason={reason}")
                        continue

                    try:
                        inserted = insert_delivery(postgres_cursor, normalized)
                        postgres_conn.commit()
                    except Exception as exc:
                        postgres_conn.rollback()
                        publish_failed_event(rabbit_channel, rabbit_queue, event, f"db_insert_error: {exc}")
                        total_processed += 1
                        print(f"[ERROR] DB insert failed, routed to RabbitMQ | error={exc}")
                        continue

                    total_processed += 1
                    valid_since_archive += 1
                    status = "OK" if inserted else "DUPLICATE"

                    print(
                        f"[{status}] match={normalized['match_id']} inning={normalized['inning']} "
                        f"over={normalized['over_number']}.{normalized['ball_number']} "
                        f"{normalized['batsman']} vs {normalized['bowler']} "
                        f"runs={normalized['runs_scored']} wicket={normalized['is_wicket']} total={total_processed}"
                    )

                    if valid_since_archive >= parquet_batch_size:
                        try:
                            archive_match_to_parquet(
                                match_id=normalized["match_id"],
                                batch_size=parquet_batch_size,
                            )
                            print("[PARQUET] Archive trigger executed.")
                        except Exception as exc:
                            print(f"[WARN] Parquet archiver trigger failed: {exc}")
                        finally:
                            valid_since_archive = 0
    except KeyboardInterrupt:
        print("\nConsumer stopped by user.")
    finally:
        try:
            postgres_cursor.close()
            postgres_conn.close()
        except Exception:
            pass

        try:
            rabbit_connection.close()
        except Exception:
            pass

        try:
            consumer.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
