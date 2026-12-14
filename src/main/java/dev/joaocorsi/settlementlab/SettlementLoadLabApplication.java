package dev.joaocorsi.settlementlab;

import dev.joaocorsi.settlementlab.adapter.in.cli.ExperimentCommands;
import dev.joaocorsi.settlementlab.adapter.in.cli.SettlementCommands;
import dev.joaocorsi.settlementlab.adapter.json.SettlementEventJson;
import dev.joaocorsi.settlementlab.adapter.out.kafka.KafkaSettlementEventPublisher;
import dev.joaocorsi.settlementlab.adapter.out.kafka.OfferSchedule;
import dev.joaocorsi.settlementlab.adapter.out.kafka.PacedPublisher;
import dev.joaocorsi.settlementlab.application.GenerateSettlementManifest;
import dev.joaocorsi.settlementlab.bootstrap.SettlementSampling;
import java.util.Arrays;
import java.util.UUID;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class SettlementLoadLabApplication {
  public static void main(String[] args) throws Exception {
    if (args.length > 0 && args[0].equals("experiment")) {
      int status = ExperimentCommands.run(Arrays.copyOfRange(args, 1, args.length));
      if (status != 0) {
        System.exit(status);
      }
      return;
    }
    var environment = System.getenv();
    var brokers = environment.getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092");
    var topic = environment.getOrDefault("SETTLEMENT_TOPIC", "synthetic-settlement-events");
    if (args.length > 0 && args[0].equals("sample")) {
      new SettlementSampling().run(args, environment, brokers, topic);
      return;
    }
    var json = new SettlementEventJson();
    var generator = new GenerateSettlementManifest();
    if (args.length > 0 && args[0].equals("pace")) {
      if (args.length != 4) {
        throw new IllegalArgumentException("Usage: pace <run-uuid> <seed> <seconds:rate,...>");
      }
      var schedule = new OfferSchedule().parse(args[3]);
      var manifest =
          generator.generate(UUID.fromString(args[1]), Long.parseLong(args[2]), schedule.size());
      try (var publisher = new KafkaSettlementEventPublisher(brokers, topic, json)) {
        new PacedPublisher().publish(publisher, manifest, schedule, System.out);
      }
      return;
    }
    var cli =
        new SettlementCommands(
            generator,
            json,
            manifest -> {
              try (var publisher = new KafkaSettlementEventPublisher(brokers, topic, json)) {
                publisher.publish(manifest);
              }
            },
            System.out,
            topic);
    if (!cli.run(args)) {
      SpringApplication.run(SettlementLoadLabApplication.class, args);
    }
  }
}
