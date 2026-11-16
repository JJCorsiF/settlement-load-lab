# Settlement Load Lab

A local Kafka and PostgreSQL environment for experimenting with synthetic settlement events.

## Run locally

Use Docker with Compose. The first build downloads dependencies and container images.

```sh
docker compose up --build -d
```

The app exposes [health](http://127.0.0.1:18080/actuator/health) on port 18080.

## Verify and stop

```sh
./mvnw verify
docker compose down
```

The host build uses the Java release configured in `pom.xml`. Stopping the stack keeps Kafka and PostgreSQL data.
