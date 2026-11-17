package dev.joaocorsi.settlementlab.adapter.json;

import java.util.UUID;

import dev.joaocorsi.settlementlab.application.GenerateSettlementManifest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

class SettlementEventJsonTest {
    private final SettlementEventJson json = new SettlementEventJson();

    @Test
    void roundTripsAllCanonicalFields() {
        // Given a settlement event
        var event = new GenerateSettlementManifest().generate(UUID.randomUUID(), 42, 1).getFirst();

        // When encoding it to JSON and decoding it again
        var decoded = json.decode(json.encode(event));

        // Then each field is preserved
        assertThat(decoded).isEqualTo(event);
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"{", "{}", "null"})
    void rejectsMalformedIncompleteAndNullPayloads(String payload) {
        // Given an invalid wire payload
        // When attempting to decode it
        var failure = catchThrowable(() -> json.decode(payload));

        // Then there is no usable event
        assertThat(failure).isInstanceOf(RuntimeException.class);
    }

    @Test
    void rejectsMissingSequenceInsteadOfReadingItAsZero() {
        // Given otherwise valid event JSON with its sequence removed
        var event = new GenerateSettlementManifest().generate(UUID.randomUUID(), 42, 1).getFirst();
        var fields = (ObjectNode) JsonMapper.builder().build().readTree(json.encode(event));
        fields.remove("sequenceNumber");

        // When decoding that payload
        var failure = catchThrowable(() -> json.decode(fields.toString()));

        // Then the missing value is rejected
        assertThat(failure).isInstanceOf(RuntimeException.class).hasMessageContaining("sequenceNumber");
    }
}
