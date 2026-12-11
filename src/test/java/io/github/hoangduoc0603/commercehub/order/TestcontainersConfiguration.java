package io.github.hoangduoc0603.commercehub.order;

import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.test.context.DynamicPropertyRegistrar;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.MountableFile;

// Chép mẫu workspace (lý do từng dòng ghi ở đó): PostgreSQL + PgBouncer transaction như pg-main trên lab, Kafka như cụm
// main. Runtime đi qua PgBouncer bằng order_app; Flyway nối thẳng postgres bằng order_migrator.
@TestConfiguration(proxyBeanMethods = false)
class TestcontainersConfiguration {

    static final String POSTGRES_IMAGE = "postgres:18.7";
    static final String PGBOUNCER_IMAGE =
            "ghcr.io/cloudnative-pg/pgbouncer:1.25.2-202609221033-trixie@sha256:b15c428057d1ffbc19fb70496911a5f1a47066dcc1315bf794f4e85ade29e2e5";
    static final int PGBOUNCER_PORT = 6432;
    static final String KAFKA_IMAGE = "apache/kafka:4.3.2";

    static final String ORDERS_TOPIC = "channel.orders";
    static final String ORDERS_DLT = "channel.orders.order-dlt";
    // DLT có số partition ≥ topic gốc: recoverer mặc định ghi vào cùng số partition (kafka.md, "Retry và DLT").
    static final int PARTITIONS = 3;

    @Bean
    Network network() {
        return Network.newNetwork();
    }

    @Bean
    PostgreSQLContainer postgres(Network network) {
        return new PostgreSQLContainer(POSTGRES_IMAGE)
                .withNetwork(network)
                .withNetworkAliases("postgres")
                .withDatabaseName("order")
                .withInitScript("testcontainers/order-roles.sql");
    }

    @Bean
    GenericContainer<?> pgbouncer(Network network, PostgreSQLContainer postgres) {
        return new GenericContainer<>(PGBOUNCER_IMAGE)
                .withNetwork(network)
                .dependsOn(postgres)
                .withCopyFileToContainer(
                        MountableFile.forClasspathResource("testcontainers/pgbouncer.ini", 0644),
                        "/etc/pgbouncer/pgbouncer.ini")
                .withCopyFileToContainer(
                        MountableFile.forClasspathResource("testcontainers/userlist.txt", 0644),
                        "/etc/pgbouncer/userlist.txt")
                .withExposedPorts(PGBOUNCER_PORT);
    }

    @Bean
    @ServiceConnection
    KafkaContainer kafka() {
        KafkaContainer kafka = new KafkaContainer(KAFKA_IMAGE).withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false");
        kafka.start();
        createTopics(kafka.getBootstrapServers());
        return kafka;
    }

    // Như KafkaTopic trên lab sẽ khai (cleanup delete; DLT giữ 14 ngày). RF 1 vì một broker.
    private static void createTopics(String bootstrapServers) {
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers))) {
            admin.createTopics(List.of(
                    new NewTopic(ORDERS_TOPIC, PARTITIONS, (short) 1),
                    new NewTopic(ORDERS_DLT, PARTITIONS, (short) 1)
                            .configs(Map.of("retention.ms", String.valueOf(14L * 24 * 3600 * 1000)))))
                    .all().get();
        } catch (Exception e) {
            throw new IllegalStateException("Could not create topics", e);
        }
    }

    @Bean
    DynamicPropertyRegistrar databaseProperties(PostgreSQLContainer postgres, GenericContainer<?> pgbouncer) {
        return registry -> {
            registry.add("spring.datasource.url", () -> "jdbc:postgresql://%s:%d/order"
                    .formatted(pgbouncer.getHost(), pgbouncer.getMappedPort(PGBOUNCER_PORT)));
            registry.add("spring.datasource.username", () -> "order_app");
            registry.add("spring.datasource.password", () -> "order_app_test");
            registry.add("spring.flyway.url", postgres::getJdbcUrl);
            registry.add("spring.flyway.user", () -> "order_migrator");
            registry.add("spring.flyway.password", () -> "order_migrator_test");
        };
    }

    // Cửa sổ nhìn vào DB cho test: superuser "test" nối thẳng postgres, bỏ qua RLS. Chỉ để ĐỌC kết quả và giữ khóa;
    // mọi lần ghi của app vẫn đi qua order_app + PgBouncer + RLS.
    @Bean
    OrderDb orderDb(PostgreSQLContainer postgres) {
        return new OrderDb(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
    }
}
