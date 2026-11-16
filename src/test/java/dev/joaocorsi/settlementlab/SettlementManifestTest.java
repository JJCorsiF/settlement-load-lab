package dev.joaocorsi.settlementlab;

import java.util.UUID;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class SettlementManifestTest {
    private static final UUID RUN = UUID.fromString("ead34c71-88c3-4419-a281-6e4b38c8ed86");

    @Test
    void regeneratesStableEventsAndCanExtendAManifestWithoutChangingItsPrefix() {
        var first = SettlementManifest.generate(RUN, 42, 3);

        assertThat(SettlementManifest.generate(RUN, 42, 3)).isEqualTo(first);
        assertThat(SettlementManifest.generate(RUN, 42, 5).subList(0, 3)).isEqualTo(first);
        assertThat(first).extracting(SettlementEvent::eventId).doesNotHaveDuplicates();
        assertThat(first).extracting(SettlementEvent::sequenceNumber).containsExactly(0L, 1L, 2L);
        assertThat(first).extracting(SettlementEvent::runId).containsOnly(RUN);
    }

    @Test
    void rejectsEmptyManifests() {
        assertThatIllegalArgumentException().isThrownBy(() -> SettlementManifest.generate(RUN, 42, 0));
    }
}
