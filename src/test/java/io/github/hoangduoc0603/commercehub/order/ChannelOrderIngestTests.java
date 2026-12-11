package io.github.hoangduoc0603.commercehub.order;

import static io.github.hoangduoc0603.commercehub.order.OrderEvent.T0;
import static io.github.hoangduoc0603.commercehub.order.OrderEvent.line;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import java.util.LinkedHashMap;
import java.util.Map;

import io.github.hoangduoc0603.commercehub.order.OrderDb.HistoryRow;
import org.junit.jupiter.api.Test;

// Case 1: áp ChannelOrderSynced đúng khi Kafka giao trùng, giao muộn, sai thứ tự (F5.2c, BR-32, BR-33).
// Seam: JSON vào topic channel.orders → trạng thái trong PostgreSQL.
class ChannelOrderIngestTests extends IngestTestSupport {

    private static final int PARTITION = 0;

    @Test
    void F5_2c_newOrderIsStoredWithLinesAndHistory() {
        OrderEvent event = OrderEvent.newOrder();

        topic.send(PARTITION, event);

        awaitApplied(event);
        var order = db.order(event.orderId()).orElseThrow();
        assertThat(order.workspaceId()).isEqualTo(event.workspaceId());
        assertThat(order.channelStatus()).isEqualTo("READY_TO_SHIP");
        assertThat(order.status()).isEqualTo("ToProcess");
        assertThat(order.totalAmountMinor()).isEqualTo(350_000L);
        assertThat(order.recipientName()).isEqualTo("Nguyễn Văn A");
        assertThat(db.lines(event.orderId())).extracting(OrderDb.LineRow::quantity).containsExactlyInAnyOrder(2, 1);
        assertThat(db.history(event.orderId()))
                .containsExactly(new HistoryRow("READY_TO_SHIP", "ToProcess", T0));
    }

    // Tolerant reader (ADR-0019): connector thêm trường mới thì order không gãy.
    @Test
    void F5_2c_unknownFieldsAreIgnored() {
        OrderEvent base = OrderEvent.newOrder();
        Map<String, Object> lineWithExtra = new LinkedHashMap<>(line(base.orderId(), "ao-thun", 2, 0, 200_000L));
        lineWithExtra.put("promotionId", "PROMO-1212");
        OrderEvent event = base.with("buyerMessage", "Giao giờ hành chính").lines(lineWithExtra);

        topic.send(PARTITION, event);

        awaitApplied(event);
        assertThat(db.lines(event.orderId())).hasSize(1);
    }

    // At-least-once: cùng một record giao hai lần (rebalance, commit offset trễ, consumer chết sau commit DB).
    @Test
    void F5_2c_redeliveryOfSameEventChangesNothing() {
        OrderEvent event = OrderEvent.newOrder();

        topic.send(PARTITION, event);
        topic.send(PARTITION, event);
        barrier(PARTITION);

        assertThat(db.lines(event.orderId())).hasSize(2);
        assertThat(db.history(event.orderId())).hasSize(1);
    }

    // Bản cũ tới sau bản mới (Backfill phát chậm hơn Poll, hoặc connector phát lại): bỏ toàn bộ, kể cả dòng đơn và
    // lịch sử, không chỉ bảng orders.
    @Test
    void F5_2c_olderEventArrivingLateIsIgnoredEntirely() {
        OrderEvent older = OrderEvent.newOrder();
        OrderEvent newer = older.at(T0.plusSeconds(60))
                .status("SHIPPED", "Shipping")
                .lines(line(older.orderId(), "ao-thun", 2, 0, 200_000L),
                        line(older.orderId(), "non", 1, 1, 150_000L));

        topic.send(PARTITION, newer);
        topic.send(PARTITION, older);
        barrier(PARTITION);

        var order = db.order(older.orderId()).orElseThrow();
        assertThat(order.channelUpdateTime()).isEqualTo(T0.plusSeconds(60));
        assertThat(order.status()).isEqualTo("Shipping");
        assertThat(db.lines(older.orderId()))
                .extracting(OrderDb.LineRow::quantity, OrderDb.LineRow::cancelledQuantity)
                .containsExactlyInAnyOrder(tuple(2, 0), tuple(1, 1));
        assertThat(db.history(older.orderId()))
                .containsExactly(new HistoryRow("SHIPPED", "Shipping", T0.plusSeconds(60)));
    }

    // Version guard là ≥, không phải >: sàn có thể đổi dữ liệu mà không tăng update_time (độ phân giải giây).
    @Test
    void F5_2c_eventWithSameUpdateTimeIsApplied() {
        OrderEvent first = OrderEvent.newOrder();
        OrderEvent sameTime = first.with("cancellationRequested", true).with("totalAmountMinor", 200_000L);

        topic.send(PARTITION, first);
        topic.send(PARTITION, sameTime);
        barrier(PARTITION);

        var order = db.order(first.orderId()).orElseThrow();
        assertThat(order.cancellationRequested()).isTrue();
        assertThat(order.totalAmountMinor()).isEqualTo(200_000L);
    }

    // BR-32: trạng thái chuẩn hóa đi theo sàn, kể cả khi đi lùi (Shopee SHIPPED → RETRY_SHIP).
    @Test
    void BR32_statusFollowsChannelEvenWhenGoingBackwards() {
        OrderEvent toProcess = OrderEvent.newOrder();
        OrderEvent shipping = toProcess.at(T0.plusSeconds(60)).status("SHIPPED", "Shipping");
        OrderEvent retry = toProcess.at(T0.plusSeconds(120)).status("RETRY_SHIP", "ReadyToShip");

        topic.send(PARTITION, toProcess);
        topic.send(PARTITION, shipping);
        topic.send(PARTITION, retry);

        awaitApplied(retry);
        assertThat(db.order(toProcess.orderId()).orElseThrow().status()).isEqualTo("ReadyToShip");
        assertThat(db.history(toProcess.orderId()))
                .extracting(HistoryRow::channelStatus, HistoryRow::status)
                .containsExactly(
                        tuple("READY_TO_SHIP", "ToProcess"),
                        tuple("SHIPPED", "Shipping"),
                        tuple("RETRY_SHIP", "ReadyToShip"));
    }

    // BR-33: trạng thái sàn lạ (status null) giữ trạng thái chuẩn hóa cũ, lưu trạng thái gốc, phần còn lại vẫn áp.
    @Test
    void BR33_unknownChannelStatusKeepsNormalizedStatusAndStoresRaw() {
        OrderEvent known = OrderEvent.newOrder();
        OrderEvent unknown = known.at(T0.plusSeconds(60))
                .status("SELLER_HOLD_NEW", null)
                .with("cancellationRequested", true);

        topic.send(PARTITION, known);
        topic.send(PARTITION, unknown);

        awaitApplied(unknown);
        var order = db.order(known.orderId()).orElseThrow();
        assertThat(order.channelStatus()).isEqualTo("SELLER_HOLD_NEW");
        assertThat(order.status()).isEqualTo("ToProcess");
        assertThat(order.cancellationRequested()).isTrue();
        assertThat(db.history(known.orderId())).last()
                .isEqualTo(new HistoryRow("SELLER_HOLD_NEW", "ToProcess", T0.plusSeconds(60)));
    }

    // BR-33 ở lần gặp đầu: chưa có trạng thái cũ để giữ.
    @Test
    void BR33_unknownChannelStatusOnFirstSightIsStoredWithoutNormalizedStatus() {
        OrderEvent event = OrderEvent.newOrder().status("SELLER_HOLD_NEW", null);

        topic.send(PARTITION, event);

        awaitApplied(event);
        var order = db.order(event.orderId()).orElseThrow();
        assertThat(order.channelStatus()).isEqualTo("SELLER_HOLD_NEW");
        assertThat(order.status()).isNull();
        assertThat(db.history(event.orderId())).extracting(HistoryRow::status).containsExactly((String) null);
    }
}
