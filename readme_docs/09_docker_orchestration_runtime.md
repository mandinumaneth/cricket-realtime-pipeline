# Docker Orchestration and Runtime Environment

## Tool

- Compose file: `docker/docker-compose.yml`

## Purpose

Docker Compose creates a reproducible local platform for all infrastructure dependencies: Kafka, Zookeeper, RabbitMQ, and PostgreSQL.

## Services

- `zookeeper`: Kafka coordination
- `kafka`: event broker with local and internal listeners
- `rabbitmq`: dead-letter queue broker with management UI
- `postgres`: relational storage for matches, deliveries, and failed logs

## Ports

- Zookeeper: 2181
- Kafka: 9092
- RabbitMQ AMQP: 5672
- RabbitMQ UI: 15672
- PostgreSQL: 5433 (host) -> 5432 (container)

## Startup Process

1. Docker network and volumes initialize.
2. Zookeeper starts.
3. Kafka starts and attaches to Zookeeper.
4. RabbitMQ starts with default user and vhost.
5. PostgreSQL starts and executes `sql/init.sql` at first initialization.

## Health and Persistence

- Health checks are configured for Kafka, RabbitMQ, and PostgreSQL.
- PostgreSQL data is persisted via Docker volume `postgres_data`.

## Process Integration

Application scripts run outside containers by default and connect through localhost ports. This keeps development simple while preserving service isolation.

## Operational Commands

- Start: `cd docker && docker compose up -d`
- Stop: `cd docker && docker compose down`
- Logs: `cd docker && docker compose logs -f`

## Why This Matters for Data Engineering

- Repeatable environment setup.
- Fast onboarding and reproducible demos.
- Clear separation between infrastructure and application code.
