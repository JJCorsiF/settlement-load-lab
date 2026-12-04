package dev.joaocorsi.settlementlab.application;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import dev.joaocorsi.settlementlab.application.port.IngestionObserver;
import dev.joaocorsi.settlementlab.application.port.SettlementEventStore;
import dev.joaocorsi.settlementlab.domain.SettlementEvent;
import java.time.Duration;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class SettlementIngestionTest {
  private final List<SettlementEvent> manifest =
      new GenerateSettlementManifest().generate(UUID.randomUUID(), 42, 3);
  private final InMemoryStore store = new InMemoryStore();
  private final Observations observations = new Observations();
  private final IngestSettlementBatch ingestion =
      new IngestSettlementBatch(
          store,
          observations,
          Runnable::run,
          1,
          false,
          Duration.ofSeconds(5),
          () -> {
            throw new AssertionError("No unfinished writes expected");
          });

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 3})
  void durablyAcceptsEveryEventInTheBatch(int size) {
    // Given a batch of the specified size
    var batch = manifest.subList(0, size);

    // When it is ingested
    ingestion.ingest(batch.size(), batch);

    // Then every event is attempted and stored
    assertThat(store.rows.values()).containsExactlyElementsOf(batch);
    assertThat(observations.attempts).isEqualTo(size);
  }

  @Test
  void acceptsDuplicatesAndPreservesTheOriginalPayload() {
    // Given a persisted event and a replay with the same identity and different contents
    var original = manifest.getFirst();
    store.insert(original);
    var changed =
        new SettlementEvent(
            original.runId(),
            original.eventId(),
            "replacement-merchant",
            original.settlementWindow(),
            original.sequenceNumber(),
            original.occurredAt(),
            original.producedAt());
    var batch = List.of(changed, manifest.get(1));

    // When a duplicate and a new event are ingested together
    ingestion.ingest(batch.size(), batch);

    // Then only the new event adds a row
    assertThat(store.rows.values()).containsExactlyInAnyOrder(original, manifest.get(1));
    assertThat(observations.attempts).isEqualTo(2);
    assertThat(observations.duplicates).isEqualTo(1);
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2})
  void propagatesWriteFailureAndAcceptsTheSameBatchAfterRecovery(int rejectSequence) {
    // Given a storage failure on one event
    store.rejectSequence = rejectSequence;

    // When the batch is ingested
    var failure = catchThrowable(() -> ingestion.ingest(manifest.size(), manifest));

    // Then the original cause propagates, earlier writes survive and later work has not started
    assertThat(failure).isSameAs(store.failure);
    assertThat(store.rows.values()).containsExactlyElementsOf(manifest.subList(0, rejectSequence));
    assertThat(observations.attempts).isEqualTo(rejectSequence + 1);

    // When the same batch is replayed after storage recovers
    store.rejectSequence = -1;
    ingestion.ingest(manifest.size(), manifest);

    // Then all rows are present and the persisted prefix was accepted as duplicates
    assertThat(store.rows.values()).containsExactlyInAnyOrderElementsOf(manifest);
    assertThat(observations.duplicates).isEqualTo(rejectSequence);
  }

  @Test
  void countsAnUndecodableDeliveryWithoutPersistingIt() {
    // Given a record that fails when the input adapter decodes it.
    var invalidRecord = new IllegalArgumentException("Invalid settlement event");
    Iterable<SettlementEvent> batch =
        () ->
            new Iterator<>() {
              @Override
              public boolean hasNext() {
                return true;
              }

              @Override
              public SettlementEvent next() {
                throw invalidRecord;
              }
            };

    // When the delivery is processed.
    var failure = catchThrowable(() -> ingestion.ingest(1, batch));

    // Then the failing delivery is counted and the failure reaches the listener.
    assertThat(failure).isSameAs(invalidRecord);
    assertThat(observations.attempts).isEqualTo(1);
    assertThat(store.rows).isEmpty();
  }

  private final class InMemoryStore implements SettlementEventStore {
    private final LinkedHashMap<List<UUID>, SettlementEvent> rows = new LinkedHashMap<>();
    private final RuntimeException failure = new IllegalStateException("storage unavailable");
    private long rejectSequence = -1;

    @Override
    public boolean insert(SettlementEvent event) {
      if (event.sequenceNumber() == rejectSequence) {
        throw failure;
      }
      return rows.putIfAbsent(List.of(event.runId(), event.eventId()), event) == null;
    }
  }

  private final class Observations implements IngestionObserver {
    private int attempts;
    private int duplicates;

    @Override
    public void batchStarted(int size) {}

    @Override
    public void deliveryAttempted() {
      attempts++;
    }

    @Override
    public void duplicateAccepted() {
      duplicates++;
    }

    @Override
    public void writeStarted() {}

    @Override
    public void writeFinished() {}
  }
}
