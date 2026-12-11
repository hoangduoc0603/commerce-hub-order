package io.github.hoangduoc0603.commercehub.order;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.IntStream;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

// Gửi vào channel.orders như connector và đọc DLT. Không dùng KafkaTemplate của app: test đứng ngoài, như một service
// khác. Gửi vào partition chỉ định để biết chắc thứ tự xử lý (Kafka chỉ giữ thứ tự trong một partition).
final class OrderTopic implements AutoCloseable {

    private final String bootstrapServers;
    private final KafkaProducer<String, byte[]> producer;

    OrderTopic(String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
        this.producer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ProducerConfig.ACKS_CONFIG, "all"),
                new StringSerializer(), new ByteArraySerializer());
    }

    void send(int partition, String key, String value) {
        sendBytes(partition, key, value.getBytes(StandardCharsets.UTF_8));
    }

    void send(int partition, OrderEvent event) {
        send(partition, event.orderId().toString(), event.json());
    }

    void sendBytes(int partition, String key, byte[] value) {
        try {
            producer.send(new ProducerRecord<>(TestcontainersConfiguration.ORDERS_TOPIC, partition, key, value)).get();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    // Đọc DLT từ đầu, trả record đầu tiên có key này (chờ tối đa timeout).
    Optional<ConsumerRecord<String, byte[]>> deadLetter(String key, Duration timeout) {
        try (var consumer = new KafkaConsumer<>(Map.<String, Object>of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false),
                new StringDeserializer(), new ByteArrayDeserializer())) {
            List<TopicPartition> partitions = IntStream.range(0, TestcontainersConfiguration.PARTITIONS)
                    .mapToObj(p -> new TopicPartition(TestcontainersConfiguration.ORDERS_DLT, p))
                    .toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            long deadline = System.nanoTime() + timeout.toNanos();
            while (System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(200))) {
                    if (key.equals(record.key())) {
                        return Optional.of(record);
                    }
                }
            }
            return Optional.empty();
        }
    }

    @Override
    public void close() {
        producer.close();
    }
}
