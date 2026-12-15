# Settlement Load Lab

Send synthetic settlement events through Kafka, store them in PostgreSQL, and verify what survives a failed batch.

## Run locally

Use Docker with Compose on Linux, or Docker Desktop on macOS or Windows. On Windows, use Linux containers. Run commands from the repository root. The first build downloads dependencies and container images.

```text
docker compose --project-name settlement-load-lab up --build --detach --wait --wait-timeout 180
```

Open the app’s [health endpoint](http://127.0.0.1:18080/actuator/health) to check that it is up. On Linux or macOS, `./scripts/demo.sh smoke` also checks the database schema and Kafka topic.

## Send a sample

Use the Java release configured in `pom.xml`. On Linux or macOS, install `unzip` if the Maven Wrapper needs to download Maven. The examples use `artifacts/` inside the project for local output. You can substitute another writable directory.

### Linux and macOS

```sh
./mvnw verify
mkdir -p artifacts
set -- target/settlement-load-lab-*.jar
jar="$1"
run=00000000-0000-0000-0000-000000000001
java -jar "$jar" manifest "$run" 31 4 > artifacts/settlement-manifest.jsonl
java -jar "$jar" produce "$run" 31 4
```

### Windows Command Prompt

```bat
mvnw.cmd verify
if not exist artifacts mkdir artifacts
for %J in (target\settlement-load-lab-*.jar) do @set "JAR=%J"
set "RUN_ID=00000000-0000-0000-0000-000000000001"
java -jar "%JAR%" manifest "%RUN_ID%" 31 4 > artifacts\settlement-manifest.jsonl
java -jar "%JAR%" produce "%RUN_ID%" 31 4
```

Reuse the run ID, seed and count to redeliver the same events. Choose a fresh run ID for a separate dataset.

## Observe a run

Run the sampler in the same terminal you used to send the sample.

Linux and macOS

```sh
java -jar "$jar" sample "$run" settlement-lab 10 artifacts/settlement-samples.csv
```

Windows Command Prompt

```bat
java -jar "%JAR%" sample "%RUN_ID%" settlement-lab 10 artifacts\settlement-samples.csv
```

Use a new CSV path. The sampler records Kafka offsets, durable rows for the run, and writer-pool activity. Use a dedicated topic and consumer group when measuring a run so the lag covers that workload. The sampler exits with an error when a required reading is unavailable.

## Configuration

`KAFKA_BOOTSTRAP_SERVERS` and `SETTLEMENT_TOPIC` select the CLI's Kafka destination. For a host app or sampler, `DB_URL`, `DB_USER` and `DB_PASSWORD` select PostgreSQL.

Set `SETTLEMENT_WRITER_TRANSACTION_HOLD=30ms` when starting the app to hold each writer transaction open before commit. The hold defaults to zero.

The app admits up to eight concurrent writes by default. For a local comparison, start the app with `SETTLEMENT_INGESTION_UNSAFE=true` to remove the admission limit while keeping the same JDBC pool. Actuator exposes `settlement.ingestion.writes.active` and `settlement.ingestion.writes.peak`. The peak is measured across the lifetime of the app process.

For a different Actuator port, set `SETTLEMENT_ACTUATOR_URL` to the base URL with a trailing slash.

## Compare bounded and unsafe ingestion

Run the comparison from a clean checkout in Bash on Linux or macOS. It uses
the project's Java, Maven Wrapper and Docker Compose prerequisites. Leave
the demo stack stopped so the disposable trials can use the local ports.

```sh
mkdir -p artifacts
./scripts/compare.sh artifacts/load-comparison
```

Use a fresh output path for each run. The runner creates three matched pairs
using the frozen profile in `scripts/pilot-profile.json` and writes
`RESULT.md`, the decision, and the raw evidence there. It removes each
trial's containers and volumes. Use `./scripts/compare.sh --help` for
calibration, diagnostics and cached-image options.

To compare a durable JSON Lines export with its expected manifest, build the
application with `./mvnw verify` and run:

```sh
./scripts/verify_manifest.sh expected.jsonl durable.jsonl
```

The verifier reports missing, unexpected, changed, and duplicate events.

## Verify and stop

```text
docker compose --project-name settlement-load-lab up -d --wait kafka postgres
```

Run `./mvnw -Dlab.integration=true verify` on Linux or macOS, or `mvnw.cmd -Dlab.integration=true verify` in Windows Command Prompt. The integration suite checks exact stored event contents, committed offsets and partial-batch replay. It also exercises a 40-event poll in both modes under the same database slowdown and checks for connection acquisition timeouts.

```text
docker compose --project-name settlement-load-lab down
```

Stopping the stack keeps Kafka and PostgreSQL data.

- [Measured overload and recovery results](docs/RESULTS.md)
- [Ingestion design and failure behavior](docs/ARCHITECTURE.md)
- [Runtime dependencies and licenses](docs/DEPENDENCIES.md)
