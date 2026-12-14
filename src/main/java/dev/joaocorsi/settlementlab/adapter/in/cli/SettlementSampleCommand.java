package dev.joaocorsi.settlementlab.adapter.in.cli;

import dev.joaocorsi.settlementlab.application.port.SettlementRunProbe;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

public final class SettlementSampleCommand {
  public Request request(String[] args) {
    if (args.length != 5 || args[2].isBlank()) {
      throw new IllegalArgumentException(
          "Usage: java -jar app.jar sample <run-uuid> <group> <sample-count> <csv-path>");
    }
    return new Request(
        UUID.fromString(args[1]), args[2], Integer.parseInt(args[3]), Path.of(args[4]));
  }

  public void run(Request request, SettlementRunProbe probe, PrintStream output) throws Exception {
    output.println(
        "observed_at,sample_ms,start_offset,end_offset,committed_offset,lag,durable_rows,"
            + "writer_active,writer_pending,writer_timeouts,writer_acquisitions,writer_acquisition_seconds,"
            + "max_batch_size_window,active_writes");
    for (int index = 0; index < request.count(); index++) {
      var timestamp = Instant.now();
      long started = System.nanoTime();
      var reading = probe.read(request.run(), request.group());
      var elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
      output.printf(
          Locale.ROOT,
          "%s,%d,%d,%d,%s,%d,%d,%.0f,%.0f,%.0f,%.0f,%.9f,%.0f,%.0f%n",
          timestamp,
          elapsed,
          reading.startOffset(),
          reading.endOffset(),
          reading.committedOffset() == null ? "" : reading.committedOffset().toString(),
          reading.lag(),
          reading.durableRows(),
          reading.writerActive(),
          reading.writerPending(),
          reading.writerTimeouts(),
          reading.writerAcquisitions(),
          reading.writerAcquisitionSeconds(),
          reading.maxBatchSize(),
          reading.activeWrites());
      if (output.checkError()) {
        throw new IOException("Could not write a complete sample");
      }
      if (index < request.count() - 1) {
        TimeUnit.NANOSECONDS.sleep(TimeUnit.SECONDS.toNanos(1) - (System.nanoTime() - started));
      }
    }
  }

  public record Request(UUID run, String group, int count, Path path) {
    public Request {
      if (count < 1) {
        throw new IllegalArgumentException("Sample count must be positive");
      }
    }
  }
}
