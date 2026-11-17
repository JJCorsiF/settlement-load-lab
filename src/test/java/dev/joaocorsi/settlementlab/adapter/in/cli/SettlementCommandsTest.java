package dev.joaocorsi.settlementlab.adapter.in.cli;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.UUID;

import dev.joaocorsi.settlementlab.adapter.json.SettlementEventJson;
import dev.joaocorsi.settlementlab.application.GenerateSettlementManifest;
import dev.joaocorsi.settlementlab.domain.SettlementEvent;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

class SettlementCommandsTest {
    private final UUID run = UUID.fromString("ead34c71-88c3-4419-a281-6e4b38c8ed86");
    private final GenerateSettlementManifest generator = new GenerateSettlementManifest();
    private final SettlementEventJson json = new SettlementEventJson();
    private final ByteArrayOutputStream output = new ByteArrayOutputStream();
    private final PrintStream printer = new PrintStream(output, false, StandardCharsets.UTF_8);

    @Test
    void exportsOneJsonLinePerEventWithoutPublishing() throws Exception {
        // Given a manifest command and a publisher that records published events
        var published = new ArrayList<SettlementEvent>();
        var cli = new SettlementCommands(generator, json, published::addAll, printer, "demo");

        // When exporting the manifest
        assertThat(cli.run(args("manifest", "2"))).isTrue();

        // Then stdout contains the expected events and no event is published
        assertThat(output.toString(StandardCharsets.UTF_8).lines().map(json::decode).toList())
                .containsExactlyElementsOf(generator.generate(run, 42, 2));
        assertThat(published).isEmpty();
    }

    @Test
    void publishesTheManifestAndPrintsAcknowledgementAfterSuccess() throws Exception {
        // Given a publisher that accepts a complete manifest
        var published = new ArrayList<SettlementEvent>();
        var cli = new SettlementCommands(generator, json, published::addAll, printer, "demo");

        // When running the produce command
        var handled = cli.run(args("produce", "2"));

        // Then publication and the acknowledgement match the requested run
        assertThat(handled).isTrue();
        assertThat(published).containsExactlyElementsOf(generator.generate(run, 42, 2));
        assertThat(output.toString(StandardCharsets.UTF_8))
                .contains("Kafka acknowledged 2 events", run.toString(), "demo");
    }

    @Test
    void printsNoAcknowledgementWhenPublicationFails() {
        // Given a publisher that cannot finish
        var failure = new IllegalStateException("broker rejected publication");
        var cli = new SettlementCommands(generator, json, batch -> {
            throw failure;
        }, printer, "demo");

        // When running the produce command
        var actual = catchThrowable(() -> cli.run(args("produce", "1")));

        // Then the failure propagates and no success is printed
        assertThat(actual).isSameAs(failure);
        assertThat(output.toString(StandardCharsets.UTF_8)).isEmpty();
    }

    @Test
    void rejectsMissingAndInvalidArgumentsWithoutPublishing() {
        // Given a publisher that records any publication
        var published = new ArrayList<SettlementEvent>();
        var cli = new SettlementCommands(generator, json, published::addAll, printer, "demo");

        // When the produce command is missing its parameters or the count is invalid
        var missingArguments = catchThrowable(() -> cli.run(new String[] {"produce"}));
        var invalidCount = catchThrowable(() -> cli.run(args("produce", "invalid")));

        // Then both invocations fail before publishing or printing an acknowledgement
        assertThat(missingArguments).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Usage");
        assertThat(invalidCount).isInstanceOf(IllegalArgumentException.class);
        assertThat(published).isEmpty();
        assertThat(output.toString(StandardCharsets.UTF_8)).isEmpty();
    }

    @Test
    void leavesApplicationStartupArgumentsForSpring() throws Exception {
        // Given an operator starting the service
        var published = new ArrayList<SettlementEvent>();
        var cli = new SettlementCommands(generator, json, published::addAll, printer, "demo");

        // When passing no arguments or a Spring option
        var empty = cli.run(new String[0]);
        var withOption = cli.run(new String[] {"--server.port=0"});

        // Then neither is handled as a CLI command
        assertThat(empty).isFalse();
        assertThat(withOption).isFalse();
        assertThat(published).isEmpty();
    }

    private String[] args(String command, String count) {
        return new String[] {command, run.toString(), "42", count};
    }
}
