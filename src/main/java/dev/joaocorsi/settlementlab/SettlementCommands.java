package dev.joaocorsi.settlementlab;

import java.util.UUID;

final class SettlementCommands {
    static final String DEFAULT_TOPIC = "synthetic-settlement-events";

    private SettlementCommands() {
    }

    static boolean run(String[] args) throws Exception {
        if (args.length == 0 || !(args[0].equals("manifest") || args[0].equals("produce"))) {
            return false;
        }
        if (args.length != 4) {
            throw new IllegalArgumentException("Usage: java -jar app.jar <manifest|produce> <run-uuid> <seed> <count>");
        }

        var runId = UUID.fromString(args[1]);
        var manifest = SettlementManifest.generate(runId, Long.parseLong(args[2]), Integer.parseInt(args[3]));
        if (args[0].equals("manifest")) {
            for (var event : manifest) {
                System.out.println(SettlementEvent.JSON.writeValueAsString(event));
            }
        } else {
            var brokers = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092");
            var topic = System.getenv().getOrDefault("SETTLEMENT_TOPIC", DEFAULT_TOPIC);
            try (var producer = new SettlementProducer(brokers, topic)) {
                producer.publish(manifest);
            }
            System.out.printf("Kafka acknowledged %d events for run %s on %s%n", manifest.size(), runId, topic);
        }
        return true;
    }
}
