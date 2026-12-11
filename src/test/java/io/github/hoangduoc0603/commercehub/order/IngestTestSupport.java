package io.github.hoangduoc0603.commercehub.order;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.testcontainers.kafka.KafkaContainer;

// Mọi test của case 1 dùng chung một context (một bộ container). Mỗi lớp test gửi vào một partition riêng, để một
// message kẹt ở lớp này không chặn thứ tự của lớp khác.
@SpringBootTest
@Import(TestcontainersConfiguration.class)
abstract class IngestTestSupport {

    // Thời gian chờ một event hợp lệ được áp. Đủ rộng cho consumer khởi động và nhận partition lần đầu.
    static final Duration APPLY_TIMEOUT = Duration.ofSeconds(30);

    @Autowired
    OrderDb db;

    @Autowired
    KafkaContainer kafka;

    OrderTopic topic;

    @BeforeEach
    void openTopic() {
        topic = new OrderTopic(kafka.getBootstrapServers());
    }

    @AfterEach
    void closeTopic() {
        topic.close();
    }

    void awaitApplied(OrderEvent event) {
        awaitApplied(event, APPLY_TIMEOUT);
    }

    // Đã áp: Order có mặt với đúng version của event.
    void awaitApplied(OrderEvent event, Duration timeout) {
        await().atMost(timeout).untilAsserted(() -> assertThat(db.order(event.orderId()))
                .hasValueSatisfying(o -> assertThat(o.channelUpdateTime()).isEqualTo(event.channelUpdateTime())));
    }

    // Rào chắn: gửi một Order khác vào cùng partition rồi chờ nó được áp. Consumer xử lý tuần tự trong một partition,
    // nên khi rào đã áp thì mọi message gửi trước nó cũng đã xử lý xong (áp hoặc bỏ).
    void barrier(int partition) {
        OrderEvent marker = OrderEvent.newOrder();
        topic.send(partition, marker);
        awaitApplied(marker);
    }
}
