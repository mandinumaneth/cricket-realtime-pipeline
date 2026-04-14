import json
import os
import time
from typing import Any, Dict

import pika
import psycopg2
from dotenv import load_dotenv

load_dotenv(override=True)


def _as_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    return json.dumps(value, ensure_ascii=True)


def main() -> None:
    rabbit_host = os.getenv("RABBITMQ_HOST", "localhost")
    rabbit_port = int(os.getenv("RABBITMQ_PORT", "5672"))
    rabbit_user = os.getenv("RABBITMQ_USER", "admin")
    rabbit_password = os.getenv("RABBITMQ_PASSWORD", "admin123")
    rabbit_queue = os.getenv("RABBITMQ_QUEUE", "ipl-failed")

    credentials = pika.PlainCredentials(rabbit_user, rabbit_password)
    connection_params = pika.ConnectionParameters(
        host=rabbit_host,
        port=rabbit_port,
        credentials=credentials,
        heartbeat=300,
        blocked_connection_timeout=300,
        connection_attempts=5,
        retry_delay=5,
    )

    print(f"Retry worker started. Listening on queue [{rabbit_queue}]...")

    while True:
        postgres_conn = None
        postgres_cursor = None
        rabbit_connection = None
        channel = None

        try:
            postgres_conn = psycopg2.connect(
                host=os.getenv("POSTGRES_HOST", "localhost"),
                port=int(os.getenv("POSTGRES_PORT", "5433")),
                dbname=os.getenv("POSTGRES_DB", "ipl_db"),
                user=os.getenv("POSTGRES_USER", "admin"),
                password=os.getenv("POSTGRES_PASSWORD", "admin123"),
            )
            postgres_cursor = postgres_conn.cursor()

            rabbit_connection = pika.BlockingConnection(connection_params)
            channel = rabbit_connection.channel()
            channel.queue_declare(queue=rabbit_queue, durable=True)
            channel.basic_qos(prefetch_count=1)

            def on_message(
                ch: pika.adapters.blocking_connection.BlockingChannel,
                method: pika.spec.Basic.Deliver,
                _properties: pika.spec.BasicProperties,
                body: bytes,
            ) -> None:
                try:
                    payload: Dict[str, Any] = json.loads(body.decode("utf-8"))
                    raw_message = _as_text(payload.get("raw_message"))
                    error_reason = str(payload.get("error_reason") or "unknown_error")

                    postgres_cursor.execute(
                        """
                        INSERT INTO balls.failed_log (raw_message, error_reason)
                        VALUES (%s, %s)
                        """,
                        (raw_message, error_reason),
                    )
                    postgres_conn.commit()
                    ch.basic_ack(delivery_tag=method.delivery_tag)
                    print(f"[FAILED-LOGGED] reason={error_reason}")
                except Exception as exc:
                    postgres_conn.rollback()
                    print(f"[RETRY-ERROR] {exc}")
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

            channel.basic_consume(queue=rabbit_queue, on_message_callback=on_message, auto_ack=False)
            channel.start_consuming()
        except KeyboardInterrupt:
            print("\nRetry worker stopped by user.")
            break
        except Exception as exc:
            print(f"[WARN] Retry worker reconnecting after error: {exc}")
            time.sleep(5)
        finally:
            try:
                if channel is not None and channel.is_open:
                    channel.stop_consuming()
            except Exception:
                pass

            try:
                if rabbit_connection is not None and rabbit_connection.is_open:
                    rabbit_connection.close()
            except Exception:
                pass

            try:
                if postgres_cursor is not None:
                    postgres_cursor.close()
                if postgres_conn is not None:
                    postgres_conn.close()
            except Exception:
                pass


if __name__ == "__main__":
    main()
