package dev.joaocorsi.settlementlab.adapter.in.cli;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.joaocorsi.settlementlab.application.port.SettlementRunProbe.Reading;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class SettlementSampleCommandTest {
  private final UUID run = UUID.randomUUID();
  private final ByteArrayOutputStream output = new ByteArrayOutputStream();
  private final PrintStream csv = new PrintStream(output);
  private final SettlementSampleCommand command = new SettlementSampleCommand();

  @Test
  void writesCsvWithAnEmptyWatermarkForAnUncommittedGroup() throws Exception {
    // Given one sample for a group that has never committed an offset.
    var request =
        command.request(new String[] {"sample", run.toString(), "trial-group", "1", "sample.csv"});

    // When the sampler reads the run.
    command.run(
        request,
        (runId, group) -> {
          assertThat(runId).isEqualTo(run);
          assertThat(group).isEqualTo("trial-group");
          return new Reading(0, 9, null, 9, 2, 8, 3, 1, 10, 1.25, 9, 4);
        },
        csv);

    // Then the output preserves the missing watermark and the observed measurements.
    var lines = output.toString(StandardCharsets.UTF_8).lines().toList();
    assertThat(lines).hasSize(2);
    assertThat(lines.getFirst()).contains("committed_offset,lag,durable_rows");
    assertThat(lines.getLast()).endsWith(",0,9,,9,2,8,3,1,10,1.250000000,9,4");
  }

  @Test
  void surfacesUnavailableMeasurementsWithoutWritingAnInventedRow() {
    // Given an unavailable required measurement.
    var request =
        command.request(new String[] {"sample", run.toString(), "trial-group", "1", "sample.csv"});
    var missing = new IOException("writer metrics unavailable");

    // When the sample fails, the caller gets the failure and the output contains no data row.
    assertThatThrownBy(
            () ->
                command.run(
                    request,
                    (runId, group) -> {
                      throw missing;
                    },
                    csv))
        .isSameAs(missing);
    assertThat(output.toString(StandardCharsets.UTF_8).lines().toList()).hasSize(1);
  }

  @ParameterizedTest
  @ValueSource(strings = {"0", "-1"})
  void rejectsNonpositiveSampleCounts(String count) {
    // Given a request for zero or fewer samples, parsing rejects an empty evidence run.
    assertThatThrownBy(
            () ->
                command.request(
                    new String[] {"sample", run.toString(), "trial-group", count, "sample.csv"}))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("positive");
  }
}
