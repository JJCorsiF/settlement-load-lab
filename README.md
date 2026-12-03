# Settlement Load Lab

Send synthetic settlement events through Kafka, store them in PostgreSQL, and verify what survives a failed batch.

## Run locally

Use Docker with Compose. The first build downloads dependencies and container images.

```sh
./scripts/demo.sh up
./scripts/demo.sh smoke
```

The app exposes [health](http://127.0.0.1:18080/actuator/health) on port 18080.

## Send a sample

Build the host CLI with `./mvnw verify`. Use the Java release configured in `pom.xml` and install `unzip` if the Maven Wrapper needs to download Maven.

```sh
run=00000000-0000-0000-0000-000000000001
java -jar target/settlement-load-lab-*.jar manifest "$run" 31 4 > /tmp/settlement-manifest.jsonl
java -jar target/settlement-load-lab-*.jar produce "$run" 31 4
```

Reuse the run ID, seed and count to redeliver the same events. Choose a fresh run ID for a separate dataset.

## Configuration

`KAFKA_BOOTSTRAP_SERVERS` and `SETTLEMENT_TOPIC` select the CLI's Kafka destination. For a host app or sampler, `DB_URL`, `DB_USER` and `DB_PASSWORD` select PostgreSQL.

Set `SETTLEMENT_WRITER_TRANSACTION_HOLD=30ms` when starting the app to hold each writer transaction open before commit. The hold defaults to zero.

## Verify and stop

```sh
./mvnw verify
docker compose --project-name settlement-load-lab up -d --wait kafka postgres
./mvnw -Dlab.integration=true verify
./scripts/demo.sh down
```

The integration suite checks exact stored event contents, committed offsets and partial-batch replay. Stopping the stack keeps Kafka and PostgreSQL data.

[Ingestion design and failure behavior](docs/ARCHITECTURE.md)
