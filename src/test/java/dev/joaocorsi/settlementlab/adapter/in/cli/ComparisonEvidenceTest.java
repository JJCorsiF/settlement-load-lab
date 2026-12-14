package dev.joaocorsi.settlementlab.adapter.in.cli;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class ComparisonEvidenceTest {
  @Test
  void drainedSamplesMustFollowTheFlush() {
    var readings =
        IntStream.rangeClosed(1, 5).mapToObj(second -> sample(second, "0", "10")).toList();
    assertThat(ComparisonEvidence.settledCompletion(readings, 10, 3)).isEqualTo(5);
    assertThat(ComparisonEvidence.settledCompletion(readings, 10, 4)).isNull();
  }

  @Test
  void activeWritesOrAMissingWatermarkResetTheStreak() {
    var readings =
        new ArrayList<>(
            List.of(
                sample(1, "0", "10"),
                sample(2, "0", "10"),
                sample(3, "1", "10"),
                sample(4, "0", "10"),
                sample(5, "0", "10"),
                sample(6, "0", ""),
                sample(7, "0", "10"),
                sample(8, "0", "10")));
    assertThat(ComparisonEvidence.settledCompletion(readings, 10, 1)).isNull();
    readings.add(sample(9, "0", "10"));
    assertThat(ComparisonEvidence.settledCompletion(readings, 10, 1)).isEqualTo(9);
  }

  @Test
  void aSamplingGapCannotEstablishThreeConsecutiveSeconds() {
    var readings =
        List.of(
            sample(1, "0", "10"), sample(2, "0", "10"), sample(4, "0", "10"), sample(5, "0", "10"));
    assertThat(ComparisonEvidence.settledCompletion(readings, 10, 1)).isNull();
  }

  @Test
  void listenerStopAndPoolTimeoutAreSeparateEvidence() {
    var evidence =
        ComparisonEvidence.listenerLifecycle(
            "settlement-lab: partitions assigned: [synthetic-settlement-events-0]\n"
                + "settlement-writer - Connection is not available, request timed out after 1000ms "
                + "(total=8, active=8, idle=0, waiting=11)\n"
                + "settlement-lab: partitions revoked: [synthetic-settlement-events-0]\n"
                + "settlement-lab: Consumer stopped\n");
    assertThat(evidence.get("assignments")).isEqualTo(List.of("synthetic-settlement-events-0"));
    assertThat(evidence.get("revoked_or_lost")).isEqualTo(List.of("synthetic-settlement-events-0"));
    assertThat(evidence.get("stopped")).isEqualTo(true);
    assertThat(evidence.get("pool_timeout_observations"))
        .isEqualTo(
            List.of(
                Map.of(
                    "timeout_ms", 1000L, "total", 8L, "active", 8L, "idle", 0L, "waiting", 11L)));
    var trial = new java.util.HashMap<String, Object>();
    trial.putAll(
        Map.of(
            "mode",
            "unbounded",
            "status",
            "incomplete",
            "writer_timeouts",
            12,
            "failed_writes",
            12,
            "remaining_rows",
            1549,
            "committed_offset",
            51,
            "max_poll_sample",
            52,
            "max_writer_pending",
            0,
            "mean_acquire_ms",
            381,
            "listener",
            evidence));
    assertThat(ComparisonEvidence.supportsTrial(trial, Map.of("pool_limit", 8, "count", 1640)))
        .isTrue();
  }

  private static Map<String, String> sample(int second, String active, String committed) {
    return Map.of(
        "observed_at",
        Instant.ofEpochSecond(second).toString(),
        "active_writes",
        active,
        "committed_offset",
        committed,
        "end_offset",
        "10",
        "durable_rows",
        "10");
  }
}
