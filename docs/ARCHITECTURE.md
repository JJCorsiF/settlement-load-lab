# Ingestion design

The producer gives each synthetic report a stable identity. One Kafka consumer reads a single partition. The listener decodes each poll in Kafka order and admits up to eight writes on virtual threads, matching the default JDBC pool size. Distinct events can commit in any order, and repeated deliveries of the same identity wait for the earlier write in that poll.

## Delivery and recovery

The listener returns successfully after all accepted writes commit, allowing Kafka to commit the batch offset. On failure or interruption, it stops submitting work, waits for accepted writes to finish, and fails the poll. Successful siblings can leave durable rows anywhere in the failed poll. If a write is still unresolved at the two-minute batch deadline, the app terminates before the group can replay in the same process. The Kafka poll interval defaults to three minutes. Keep it above the batch deadline when overriding `SETTLEMENT_INGESTION_BATCH_DEADLINE`.

After resolving the failure, restart with the same consumer group to replay the poll. Use `SETTLEMENT_INGESTION_UNSAFE=true` for a local comparison with admission disabled and the same transaction and pool settings.

PostgreSQL uses `(run_id, event_id)` as the key. An insert for an existing key preserves the original payload. This lets at-least-once delivery tolerate a database commit followed by a failed or interrupted offset commit. To verify recovery, check both the committed offset and the stored event identities and payloads.

## Application boundaries

The domain defines valid settlement reports and their identity. Application use cases generate manifests and decide when a batch succeeds. Ports express publishing, storage and observation. Adapters handle Kafka delivery, PostgreSQL writes, JSON and Micrometer. Spring assembles them at startup. This keeps domain rules usable without infrastructure and lets integration tests exercise the delivery and persistence contracts against real services.

## Controlled database slowdown

The optional hold runs inside the write transaction after the insert. PostgreSQL retains the writer connection until the hold and commit finish, and a statement timeout rolls the insert back.

## Observing ingestion

The sampler reads PostgreSQL through a separate connection, so counting rows leaves the writer pool available to the consumer. Kafka offsets show broker and group progress. Durable row counts show storage progress. A sample contains readings taken across services and can span changes in either system.
