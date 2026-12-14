package dev.joaocorsi.settlementlab.adapter.out.kafka;

import java.util.ArrayList;
import java.util.List;

public final class OfferSchedule {
  public List<Long> parse(String phases) {
    var offsets = new ArrayList<Long>();
    long phaseStart = 0;
    for (var phase : phases.split(",", -1)) {
      var parts = phase.split(":", -1);
      if (parts.length != 2) {
        throw new IllegalArgumentException("Supply phases as seconds:events-per-second");
      }
      int seconds = Integer.parseInt(parts[0]);
      int rate = Integer.parseInt(parts[1]);
      if (seconds < 1
          || seconds > 3600
          || rate < 0
          || (long) seconds * rate + offsets.size() > 100_000) {
        throw new IllegalArgumentException(
            "Phase duration or manifest size is outside the experiment limit");
      }
      for (long event = 0; event < (long) seconds * rate; event++) {
        offsets.add(phaseStart + event * 1_000_000_000 / rate);
      }
      phaseStart += seconds * 1_000_000_000L;
    }
    return List.copyOf(offsets);
  }
}
