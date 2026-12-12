package com.fulfil.orders;

import java.util.Map;
import net.javacrumbs.shedlock.core.LockProvider;
import net.javacrumbs.shedlock.provider.jdbctemplate.JdbcTemplateLockProvider;
import net.javacrumbs.shedlock.spring.annotation.EnableSchedulerLock;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
@EnableSchedulerLock(defaultLockAtMostFor = "PT30S")
public class OrdersApplication {
    public static void main(String[] args) {
        Directory directory = new Directory(System.getenv("CONSUL_URL"));
        SpringApplication app = new SpringApplication(OrdersApplication.class);
        app.setDefaultProperties(Map.of(
            "spring.datasource.url", "jdbc:postgresql://" + directory.address("orders-db") + "/orders",
            "spring.kafka.bootstrap-servers", directory.address("kafka"),
            "fulfil.collector", directory.url("collector"),
            "fulfil.jwks", directory.url("keycloak") + "/realms/fulfil/protocol/openid-connect/certs"
        ));
        app.run(args);
    }

    @Bean
    LockProvider locks(JdbcTemplate db) {
        return new JdbcTemplateLockProvider(JdbcTemplateLockProvider.Configuration.builder()
            .withJdbcTemplate(db).usingDbTime().build());
    }
}
