package dev.joaocorsi.settlementlab;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class SettlementLoadLabApplication {
    public static void main(String[] args) throws Exception {
        if (!SettlementCommands.run(args)) {
            SpringApplication.run(SettlementLoadLabApplication.class, args);
        }
    }
}
