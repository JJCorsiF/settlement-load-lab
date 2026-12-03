package dev.joaocorsi.settlementlab;

import dev.joaocorsi.settlementlab.adapter.in.cli.SettlementCommands;
import dev.joaocorsi.settlementlab.adapter.json.SettlementEventJson;
import dev.joaocorsi.settlementlab.adapter.out.kafka.KafkaSettlementEventPublisher;
import dev.joaocorsi.settlementlab.application.GenerateSettlementManifest;
import dev.joaocorsi.settlementlab.bootstrap.SettlementSampling;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class SettlementLoadLabApplication {
  public static void main(String[] args) throws Exception {
    var environment = System.getenv();
    var brokers = environment.getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092");
    var topic = environment.getOrDefault("SETTLEMENT_TOPIC", "synthetic-settlement-events");
    if (args.length > 0 && args[0].equals("sample")) {
      new SettlementSampling().run(args, environment, brokers, topic);
      return;
    }
    var json = new SettlementEventJson();
    var cli =
        new SettlementCommands(
            new GenerateSettlementManifest(),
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
