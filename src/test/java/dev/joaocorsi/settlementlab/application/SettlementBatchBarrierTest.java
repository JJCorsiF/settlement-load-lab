package dev.joaocorsi.settlementlab.application;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.joaocorsi.settlementlab.adapter.out.metrics.MicrometerIngestionObserver;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class SettlementBatchBarrierTest {
  private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
  private final MicrometerIngestionObserver observer = new MicrometerIngestionObserver(metrics);

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void changesOnlyAdmissionWhenUnsafeModeIsEnabled(boolean unsafe) throws Exception {
    var manifest = new GenerateSettlementManifest().generate(UUID.randomUUID(), 31, 3);
    int expectedPeak = unsafe ? 3 : 2;
    var active = new CountDownLatch(expectedPeak);
    var finish = new CountDownLatch(1);
    var runner =
        new IngestSettlementBatch(
            event -> {
              assertThat(Thread.currentThread().isVirtual()).isTrue();
              active.countDown();
              await(finish);
              return true;
            },
            observer,
            Thread::startVirtualThread,
            2,
            unsafe,
            Duration.ofSeconds(10),
            SettlementBatchBarrierTest::unexpectedHalt);
    var poll =
        new FutureTask<Void>(
            () -> {
              runner.ingest(manifest.size(), manifest);
              return null;
            });
    Thread.startVirtualThread(poll);
    try {
      await(active);
      assertThat(writes("active")).isEqualTo(expectedPeak);
      assertThatThrownBy(() -> poll.get(100, MILLISECONDS)).isInstanceOf(TimeoutException.class);
    } finally {
      finish.countDown();
    }
    poll.get(5, SECONDS);
    assertThat(writes("peak")).isEqualTo(expectedPeak);
    assertThat(writes("active")).isZero();
  }

  @Test
  void drainsAnAcceptedWriteWhenItsSiblingFailsAndTheListenerIsInterrupted() throws Exception {
    var manifest = new GenerateSettlementManifest().generate(UUID.randomUUID(), 31, 2);
    var running = new CountDownLatch(1);
    var finish = new CountDownLatch(1);
    var failed = new CountDownLatch(1);
    var interruptRestored = new AtomicBoolean();
    var replaying = new AtomicBoolean();
    var writeFailure = new IllegalStateException("injected write failure");
    var runner =
        new IngestSettlementBatch(
            event -> {
              if (replaying.get()) {
                return true;
              }
              if (event.sequenceNumber() == 1) {
                await(running);
                throw writeFailure;
              }
              running.countDown();
              await(finish);
              return true;
            },
            observer,
            task ->
                Thread.startVirtualThread(
                    () -> {
                      task.run();
                      failed.countDown();
                    }),
            2,
            false,
            Duration.ofSeconds(10),
            SettlementBatchBarrierTest::unexpectedHalt);
    var poll =
        new FutureTask<Void>(
            () -> {
              try {
                runner.ingest(manifest.size(), manifest);
                return null;
              } finally {
                interruptRestored.set(Thread.currentThread().isInterrupted());
              }
            });
    var listener = Thread.startVirtualThread(poll);
    try {
      await(failed);
      listener.interrupt();
      assertThatThrownBy(() -> poll.get(100, MILLISECONDS)).isInstanceOf(TimeoutException.class);
      assertThat(writes("active")).isEqualTo(1);
    } finally {
      finish.countDown();
    }
    assertThatThrownBy(() -> poll.get(5, SECONDS))
        .isInstanceOf(ExecutionException.class)
        .hasCause(writeFailure);
    assertThat(interruptRestored).isTrue();
    assertThat(writes("active")).isZero();
    replaying.set(true);
    runner.ingest(manifest.size(), manifest);
  }

  @Test
  void releasesAdmissionAfterSubmissionRejection() {
    var manifest = new GenerateSettlementManifest().generate(UUID.randomUUID(), 31, 1);
    var reject = new AtomicBoolean(true);
    var written = new AtomicBoolean();
    var runner =
        new IngestSettlementBatch(
            event -> {
              written.set(true);
              return true;
            },
            observer,
            task -> {
              if (reject.getAndSet(false)) {
                throw new RejectedExecutionException("injected rejection");
              }
              Thread.startVirtualThread(task);
            },
            1,
            false,
            Duration.ofSeconds(2),
            SettlementBatchBarrierTest::unexpectedHalt);

    assertThatThrownBy(() -> runner.ingest(manifest.size(), manifest))
        .isInstanceOf(RejectedExecutionException.class);
    assertThat(written).isFalse();
    runner.ingest(manifest.size(), manifest);
    assertThat(written).isTrue();
  }

  @Test
  void interruptsAdmissionWithoutStartingTheNextWrite() throws Exception {
    var manifest = new GenerateSettlementManifest().generate(UUID.randomUUID(), 31, 2);
    var firstStarted = new CountDownLatch(1);
    var finish = new CountDownLatch(1);
    var interruptRestored = new AtomicBoolean();
    var runner =
        new IngestSettlementBatch(
            event -> {
              firstStarted.countDown();
              await(finish);
              return true;
            },
            observer,
            Thread::startVirtualThread,
            1,
            false,
            Duration.ofSeconds(10),
            SettlementBatchBarrierTest::unexpectedHalt);
    var poll =
        new FutureTask<Void>(
            () -> {
              try {
                runner.ingest(manifest.size(), manifest);
                return null;
              } finally {
                interruptRestored.set(Thread.currentThread().isInterrupted());
              }
            });
    var listener = Thread.startVirtualThread(poll);
    try {
      await(firstStarted);
      listener.interrupt();
      assertThatThrownBy(() -> poll.get(100, MILLISECONDS)).isInstanceOf(TimeoutException.class);
    } finally {
      finish.countDown();
    }
    assertThatThrownBy(() -> poll.get(5, SECONDS))
        .isInstanceOf(ExecutionException.class)
        .hasRootCauseInstanceOf(InterruptedException.class);
    assertThat(interruptRestored).isTrue();
    assertThat(metrics.get("settlement.ingestion.delivery.attempts").counter().count())
        .isEqualTo(1);
    runner.ingest(manifest.size(), manifest);
    assertThat(metrics.get("settlement.ingestion.delivery.attempts").counter().count())
        .isEqualTo(3);
  }

  @Test
  void requestsTerminationWhileTheWriteIsStillUnresolved() {
    var manifest = new GenerateSettlementManifest().generate(UUID.randomUUID(), 31, 1);
    var finish = new CountDownLatch(1);
    var terminationRequested = new AtomicBoolean();
    var runner =
        new IngestSettlementBatch(
            event -> {
              await(finish);
              return true;
            },
            observer,
            Thread::startVirtualThread,
            1,
            false,
            Duration.ofSeconds(2),
            () -> {
              assertThat(writes("active")).isEqualTo(1);
              terminationRequested.set(true);
            });
    try {
      assertThatThrownBy(() -> runner.ingest(manifest.size(), manifest))
          .isInstanceOf(IllegalStateException.class)
          .hasCauseInstanceOf(TimeoutException.class);
      assertThat(terminationRequested).isTrue();
    } finally {
      finish.countDown();
    }
  }

  private double writes(String metric) {
    return metrics.get("settlement.ingestion.writes." + metric).gauge().value();
  }

  private static void await(CountDownLatch latch) {
    try {
      assertThat(latch.await(5, SECONDS)).isTrue();
    } catch (InterruptedException error) {
      Thread.currentThread().interrupt();
      throw new AssertionError(error);
    }
  }

  private static void unexpectedHalt() {
    throw new AssertionError("Expected every worker to finish");
  }
}
