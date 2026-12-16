# Ingestion design

The producer gives each synthetic report a stable identity. One Kafka consumer reads a single partition. The listener decodes each poll in Kafka order and admits up to eight writes on virtual threads, matching the default JDBC pool size. Distinct events can commit in any order, and repeated deliveries of the same identity wait for the earlier write in that poll.

## Where work waits during overload

With eight write tasks and eight writer connections, the consumer limits how many tasks can compete for PostgreSQL. When writes slow down, later events remain in Kafka or wait in the current poll, and the committed offset advances only after the whole poll succeeds.
The unsafe mode submits the poll without the admission limit. Once all eight connections are busy, additional writes wait inside Hikari and can time out. The [matched trial](RESULTS.md#evidence-from-one-matched-pair) records that queue alongside the resulting listener failure.
The limit protects the database connection budget and can increase time spent waiting in Kafka during a peak. Sustained input above the drain rate still grows the backlog.

## Delivery and recovery

The listener returns successfully after all accepted writes commit, allowing Kafka to commit the batch offset. On failure or interruption, it stops submitting work, waits for accepted writes to finish, and fails the poll. Successful siblings can leave durable rows anywhere in the failed poll. If a write is still unresolved at the two-minute batch deadline, the app terminates before the group can replay in the same process. The Kafka poll interval defaults to three minutes. Keep it above the batch deadline when overriding `SETTLEMENT_INGESTION_BATCH_DEADLINE`.

After resolving the failure, restart with the same consumer group to replay the poll. Use `SETTLEMENT_INGESTION_UNSAFE=true` for a local comparison with admission disabled and the same transaction and pool settings.

PostgreSQL uses `(run_id, event_id)` as the key. An insert for an existing key preserves the original payload. This lets at-least-once delivery tolerate a database commit followed by a failed or interrupted offset commit. To verify recovery, check both the committed offset and the stored event identities and payloads. The [process-level replay test](../src/test/java/dev/joaocorsi/settlementlab/integration/IngestionIntegrationTest.java) kills the consumer after it commits a write and before the polling thread can acknowledge the batch. It restarts the same consumer group and checks that the replay preserves the original payloads and advances the offset.

## Application boundaries

The domain defines valid settlement reports and their identity. Application use cases generate manifests and decide when a batch succeeds. Ports express publishing, storage and observation. Adapters handle Kafka delivery, PostgreSQL writes, JSON and Micrometer. Spring assembles them at startup. This keeps domain rules usable without infrastructure and lets integration tests exercise the delivery and persistence contracts against real services.

## Controlled database slowdown

The optional hold runs inside the write transaction after the insert. PostgreSQL retains the writer connection until the hold and commit finish, and a statement timeout rolls the insert back.

## Observing ingestion

The sampler reads PostgreSQL through a separate connection, so counting rows leaves the writer pool available to the consumer. Kafka offsets show broker and group progress. Durable row counts show storage progress. A sample contains readings taken across services and can span changes in either system.
