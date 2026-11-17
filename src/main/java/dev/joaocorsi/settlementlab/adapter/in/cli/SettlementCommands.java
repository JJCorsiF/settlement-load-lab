package dev.joaocorsi.settlementlab.adapter.in.cli;

import java.io.PrintStream;
import java.util.UUID;

import dev.joaocorsi.settlementlab.adapter.json.SettlementEventJson;
import dev.joaocorsi.settlementlab.application.GenerateSettlementManifest;
import dev.joaocorsi.settlementlab.application.port.SettlementEventPublisher;

public final class SettlementCommands {
    private final GenerateSettlementManifest generator;
    private final SettlementEventJson json;
    private final SettlementEventPublisher publisher;
    private final PrintStream output;
    private final String topic;

    public SettlementCommands(GenerateSettlementManifest generator, SettlementEventJson json,
            SettlementEventPublisher publisher, PrintStream output, String topic) {
        this.generator = generator;
        this.json = json;
        this.publisher = publisher;
        this.output = output;
        this.topic = topic;
    }

    public boolean run(String[] args) throws InterruptedException {
        if (args.length == 0 || !(args[0].equals("manifest") || args[0].equals("produce"))) {
            return false;
        }
        if (args.length != 4) {
            throw new IllegalArgumentException("Usage: java -jar app.jar <manifest|produce> <run-uuid> <seed> <count>");
        }

        var runId = UUID.fromString(args[1]);
        var manifest = generator.generate(runId, Long.parseLong(args[2]), Integer.parseInt(args[3]));
        if (args[0].equals("manifest")) {
            for (var event : manifest) {
                output.println(json.encode(event));
            }
        } else {
            publisher.publish(manifest);
            output.printf("Kafka acknowledged %d events for run %s on %s%n", manifest.size(), runId, topic);
        }
        return true;
    }
}
