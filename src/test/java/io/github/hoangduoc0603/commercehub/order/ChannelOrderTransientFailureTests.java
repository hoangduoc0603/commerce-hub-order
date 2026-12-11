package io.github.hoangduoc0603.commercehub.order;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;

import org.junit.jupiter.api.Test;

// Case 1: lỗi tạm thời của DB thì retry tới khi được, KHÔNG vào DLT, không mất event (spec G1, "Nhận event").
class ChannelOrderTransientFailureTests extends IngestTestSupport {

    private static final int PARTITION = 2;

    @Test
    void transientDatabaseErrorIsRetriedNotDeadLettered() throws Exception {
        OrderEvent event = OrderEvent.newOrder();

        // Bảng orders bị khóa 6 s; order_app chờ tối đa 2 s (lock_timeout) rồi nhận lỗi 55P03. Consumer gặp ít nhất hai
        // lần lỗi trước khi khóa được nhả.
        try (var lock = db.lockOrdersTable()) {
            topic.send(PARTITION, event);
            Thread.sleep(6_000);
        }

        awaitApplied(event, Duration.ofSeconds(60));
        assertThat(topic.deadLetter(event.orderId().toString(), Duration.ofSeconds(3))).isEmpty();
    }
}
