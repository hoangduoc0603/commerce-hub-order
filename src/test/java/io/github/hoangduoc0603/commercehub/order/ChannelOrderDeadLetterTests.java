package io.github.hoangduoc0603.commercehub.order;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

// Case 1: lỗi vĩnh viễn vào DLT channel.orders.order-dlt NGAY, không chặn partition (spec G1, "Event JSON",
// "Nhận event"; kafka.md, "Retry và DLT").
//
// "Ngay" kiểm gián tiếp: event hợp lệ gửi SAU message hỏng, cùng partition, phải được áp trong 10 s. Consumer cần thứ
// tự theo key nên retry là retry chặn: còn retry message hỏng (backoff 1 s → 60 s, tổng khoảng 5 phút) thì event sau
// không thể áp kịp.
class ChannelOrderDeadLetterTests extends IngestTestSupport {

    private static final int PARTITION = 1;
    private static final Duration AT_ONCE = Duration.ofSeconds(10);

    @Test
    void malformedJsonGoesToDltAtOnceWithOriginalBytes() {
        String key = "malformed-" + UUID.randomUUID();
        byte[] garbage = "{\"orderId\": \"01a2".getBytes(StandardCharsets.UTF_8);
        OrderEvent next = OrderEvent.newOrder();

        topic.sendBytes(PARTITION, key, garbage);
        topic.send(PARTITION, next);

        awaitApplied(next, AT_ONCE);
        ConsumerRecord<String, byte[]> dead = topic.deadLetter(key, AT_ONCE).orElseThrow();
        // Phát lại từ DLT cần đúng byte gốc, không phải bản đã qua tay consumer.
        assertThat(dead.value()).isEqualTo(garbage);
        assertThat(dead.headers().lastHeader("kafka_dlt-exception-fqcn")).isNotNull();
    }

    // Thiếu workspaceId thì không biết ghi vào Workspace nào (RLS): không retry được.
    @Test
    void eventWithoutWorkspaceIdGoesToDltAtOnce() {
        OrderEvent invalid = OrderEvent.newOrder().without("workspaceId");
        OrderEvent next = OrderEvent.newOrder();

        topic.send(PARTITION, invalid);
        topic.send(PARTITION, next);

        awaitApplied(next, AT_ONCE);
        assertDeadLettered(invalid);
        assertThat(db.order(invalid.orderId())).isEmpty();
    }

    // Thiếu version thì không so được bản nào mới hơn.
    @Test
    void eventWithoutChannelUpdateTimeGoesToDltAtOnce() {
        OrderEvent invalid = OrderEvent.newOrder().without("channelUpdateTime");
        OrderEvent next = OrderEvent.newOrder();

        topic.send(PARTITION, invalid);
        topic.send(PARTITION, next);

        awaitApplied(next, AT_ONCE);
        assertDeadLettered(invalid);
        assertThat(db.order(invalid.orderId())).isEmpty();
    }

    // Dòng đơn số lượng âm: dữ liệu sai, retry bao nhiêu lần cũng sai.
    @Test
    void eventWithNegativeLineQuantityGoesToDltAtOnce() {
        OrderEvent base = OrderEvent.newOrder();
        OrderEvent invalid = base.lines(OrderEvent.line(base.orderId(), "ao-thun", -1, 0, 200_000L));
        OrderEvent next = OrderEvent.newOrder();

        topic.send(PARTITION, invalid);
        topic.send(PARTITION, next);

        awaitApplied(next, AT_ONCE);
        assertDeadLettered(invalid);
        assertThat(db.order(invalid.orderId())).isEmpty();
    }

    // Record trong DLT vẫn mang đủ dữ liệu để phát lại sau khi sửa (runbook ticket 38).
    private void assertDeadLettered(OrderEvent event) {
        ConsumerRecord<String, byte[]> dead = topic.deadLetter(event.orderId().toString(), AT_ONCE).orElseThrow();
        assertThat(new String(dead.value(), StandardCharsets.UTF_8)).contains(event.orderId().toString());
        assertThat(dead.headers().lastHeader("kafka_dlt-exception-fqcn")).isNotNull();
    }
}
