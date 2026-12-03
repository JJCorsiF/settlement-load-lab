# Ingestion design

The producer gives each synthetic report a stable identity. A single Kafka partition and consumer keep ordering and offset behavior easy to observe. The listener processes each poll in order, and each JDBC write commits independently to PostgreSQL.

## Delivery and recovery

Kafka commits the batch offset after the listener finishes. If a write fails, the listener stops and the failed poll stays uncommitted. Rows committed earlier in that poll remain durable. After the cause is resolved, restarting with the same consumer group lets Kafka redeliver the poll.

PostgreSQL uses `(run_id, event_id)` as the key. An insert for an existing key preserves the original payload. This lets at-least-once delivery tolerate a database commit followed by a failed or interrupted offset commit. To verify recovery, check both the committed offset and the stored event identities and payloads.

## Application boundaries

The domain defines valid settlement reports and their identity. Application use cases generate manifests and decide when a batch succeeds. Ports express publishing, storage and observation. Adapters handle Kafka delivery, PostgreSQL writes, JSON and Micrometer. Spring assembles them at startup. This keeps domain rules usable without infrastructure and lets integration tests exercise the delivery and persistence contracts against real services.

## Controlled database slowdown

The optional hold runs inside the write transaction after the insert. PostgreSQL retains the writer connection until the hold and commit finish, and a statement timeout rolls the insert back.

## Observing ingestion

The sampler reads PostgreSQL through a separate connection, so counting rows leaves the writer pool available to the consumer. Kafka offsets show broker and group progress. Durable row counts show storage progress. A sample contains readings taken across services and can span changes in either system.
