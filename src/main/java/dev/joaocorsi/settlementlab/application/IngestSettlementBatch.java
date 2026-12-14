package dev.joaocorsi.settlementlab.application;

import static java.util.concurrent.TimeUnit.NANOSECONDS;

import dev.joaocorsi.settlementlab.application.port.IngestionObserver;
import dev.joaocorsi.settlementlab.application.port.SettlementEventStore;
import dev.joaocorsi.settlementlab.domain.SettlementEvent;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.FutureTask;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

public final class IngestSettlementBatch {
  private final SettlementEventStore store;
  private final IngestionObserver observer;
  private final Executor executor;
  private final Semaphore admission;
  private final long deadlineNanos;
  private final Runnable halt;

  public IngestSettlementBatch(
      SettlementEventStore store,
      IngestionObserver observer,
      Executor executor,
      int limit,
      boolean unsafe,
      Duration deadline,
      Runnable halt) {
    if (limit < 1 || deadline.isZero() || deadline.isNegative()) {
      throw new IllegalArgumentException("Admission limit and batch deadline must be positive");
    }
    this.store = store;
    this.observer = observer;
    this.executor = executor;
    admission = unsafe ? null : new Semaphore(limit);
    deadlineNanos = deadline.toNanos();
    this.halt = halt;
  }

  public void ingest(int size, Iterable<SettlementEvent> batch) {
    long deadline = System.nanoTime() + deadlineNanos;
    observer.batchStarted(size);
    var failure = new AtomicReference<Throwable>();
    var accepted = new ArrayList<FutureTask<Void>>(size);
    var lastWrite = new HashMap<EventKey, FutureTask<Void>>();
    boolean interrupted = false;
    try {
      var records = batch.iterator();
      while (failure.get() == null && records.hasNext()) {
        acquire(deadline);
        boolean submitted = false;
        try {
          if (failure.get() != null) {
            break;
          }
          // Count bad payloads and decode Kafka records on the listener thread.
          observer.deliveryAttempted();
          var event = records.next();
          var key = new EventKey(event.runId(), event.eventId());
          var previous = lastWrite.get(key);
          if (previous != null) {
            // Preserve first-write-wins for repeated identities in the same poll.
            await(previous, deadline, failure);
          }
          if (failure.get() != null) {
            break;
          }
          checkDeadline(deadline);
          var task =
              new FutureTask<Void>(
                  () -> {
                    write(event, failure);
                    return null;
                  });
          executor.execute(task);
          submitted = true;
          accepted.add(task);
          lastWrite.put(key, task);
        } finally {
          if (!submitted) {
            release();
          }
        }
      }
    } catch (InterruptedException error) {
      interrupted = true;
      failure.compareAndSet(null, error);
    } catch (TimeoutException | RuntimeException | Error error) {
      failure.compareAndSet(null, error);
    }

    try {
      for (var task : accepted) {
        while (true) {
          try {
            await(task, deadline, failure);
            break;
          } catch (InterruptedException error) {
            interrupted = true;
            failure.compareAndSet(null, error);
          } catch (TimeoutException error) {
            // A worker could still commit. Prevent replay in this process.
            halt.run();
            var timeout =
                new IllegalStateException("Batch deadline expired with unfinished writes", error);
            if (failure.get() != null) {
              timeout.addSuppressed(failure.get());
            }
            throw timeout;
          }
        }
      }
    } finally {
      if (Thread.interrupted()) {
        interrupted = true;
        failure.compareAndSet(null, new InterruptedException("Settlement listener interrupted"));
      }
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }

    switch (failure.get()) {
      case null -> {}
      case RuntimeException error -> throw error;
      case Error error -> throw error;
      case Throwable error -> throw new IllegalStateException("Settlement batch failed", error);
    }
  }

  private void acquire(long deadline) throws InterruptedException, TimeoutException {
    long remaining = checkDeadline(deadline);
    if (admission != null && !admission.tryAcquire(remaining, NANOSECONDS)) {
      throw new TimeoutException("Batch deadline expired before admission");
    }
  }

  private static long checkDeadline(long deadline) throws InterruptedException, TimeoutException {
    if (Thread.interrupted()) {
      throw new InterruptedException("Settlement listener interrupted");
    }
    long remaining = deadline - System.nanoTime();
    if (remaining <= 0) {
      throw new TimeoutException("Batch deadline expired before submission");
    }
    return remaining;
  }

  private void release() {
    if (admission != null) {
      admission.release();
    }
  }

  private void write(SettlementEvent event, AtomicReference<Throwable> failure) {
    try {
      observer.writeStarted();
      try {
        long started = System.nanoTime();
        if (store.insert(event)) {
          observer.eventStored(event, System.nanoTime() - started);
        } else {
          observer.duplicateAccepted();
        }
      } finally {
        observer.writeFinished();
      }
    } catch (RuntimeException | Error error) {
      failure.compareAndSet(null, error);
      observer.writeFailed();
      throw error;
    } finally {
      release();
    }
  }

  private static void await(
      FutureTask<Void> task, long deadline, AtomicReference<Throwable> failure)
      throws InterruptedException, TimeoutException {
    try {
      task.get(Math.max(0, deadline - System.nanoTime()), NANOSECONDS);
    } catch (ExecutionException error) {
      failure.compareAndSet(null, error.getCause());
    }
  }

  private record EventKey(UUID runId, UUID eventId) {}
}
