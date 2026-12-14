package dev.joaocorsi.settlementlab.application.port;

import java.util.UUID;

@FunctionalInterface
public interface SettlementRunProbe {
  Reading read(UUID run, String group) throws Exception;

  record Reading(
      long startOffset,
      long endOffset,
      Long committedOffset,
      long lag,
      long durableRows,
      double writerActive,
      double writerPending,
      double writerTimeouts,
      double writerAcquisitions,
      double writerAcquisitionSeconds,
      double maxBatchSize,
      double activeWrites) {}
}
