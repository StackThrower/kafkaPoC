kafka-poc

Spring Boot service that consumes JSON messages from Kafka, validates & normalizes them, and writes to PostgreSQL in batches. Metrics are exposed via Micrometer Prometheus and available at /actuator/prometheus.

Quick start (dev):

1. Start PostgreSQL and Kafka locally (or use Docker). Set environment variables as needed.

2. Build the project:

   mvn package -DskipTests

3. Run the service with environment variables (example):

   DB_HOST=localhost DB_PORT=5432 DB_NAME=postgres DB_USER=postgres DB_PASSWORD=postgres \
   KAFKA_BOOTSTRAP=localhost:9092 java -jar target/kafka-poc-1.0-SNAPSHOT.jar

Metrics & monitoring:

- Prometheus scrape endpoint: http://localhost:8080/actuator/prometheus
- Health: http://localhost:8080/actuator/health

Grafana:
- Configure Prometheus as a data source and create dashboards using the metrics prefixed with `kafka_poc.*`.

Notes & next steps:
- Configure a DLQ for poison messages instead of ack-ing them silently.
- Add integration tests and better error handling/retries for DB failures.
- Secure actuator endpoints in production.

