package io.github.hoangduoc0603.commercehub.order;

import static io.github.hoangduoc0603.commercehub.order.OrderEvent.T0;
import static io.github.hoangduoc0603.commercehub.order.OrderEvent.line;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import io.github.hoangduoc0603.commercehub.order.application.CurrentWorkspace;
import io.github.hoangduoc0603.commercehub.order.application.port.in.ChannelOrderSynced;
import io.github.hoangduoc0603.commercehub.order.application.port.in.OrderIngest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

// Case 1: hai consumer cùng áp một Order cùng lúc. Trong một partition Kafka giao tuần tự, nhưng trong rebalance có
// khoảng thời gian consumer cũ (chưa biết mình mất partition, hoặc đang xử lý dở lô cuối) và consumer mới cùng xử lý
// các record của cùng partition. Seam: cổng OrderIngest, gọi từ hai luồng.
class OrderIngestConcurrencyTests extends IngestTestSupport {

    private static final int ROUNDS = 30;

    @Autowired
    OrderIngest ingest;

    // Mỗi vòng là một Order MỚI: cả hai luồng cùng thấy "chưa có Order" (tranh chấp lần gặp đầu), rồi một luồng áp
    // bản cũ, một luồng áp bản mới. Kết quả phải luôn là bản mới, và không luồng nào ném lỗi.
    @Test
    void F5_2c_twoConsumersApplyingSameOrderConcurrentlyKeepNewest() throws Exception {
        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            for (int round = 0; round < ROUNDS; round++) {
                OrderEvent base = OrderEvent.newOrder();
                OrderEvent older = base.at(T0.plusSeconds(10));
                OrderEvent newer = base.at(T0.plusSeconds(20))
                        .status("SHIPPED", "Shipping")
                        .lines(line(base.orderId(), "ao-thun", 2, 1, 200_000L),
                                line(base.orderId(), "non", 1, 0, 150_000L));

                CyclicBarrier start = new CyclicBarrier(2);
                List<Future<?>> results = new ArrayList<>();
                // Đổi thứ tự nộp mỗi vòng để không luồng nào luôn chạy trước.
                List<OrderEvent> pair = round % 2 == 0 ? List.of(older, newer) : List.of(newer, older);
                for (OrderEvent event : pair) {
                    ChannelOrderSynced record = event.toRecord();
                    results.add(pool.submit(() -> {
                        start.await();
                        return CurrentWorkspace.callIn(record.workspaceId(), () -> {
                            ingest.apply(record);
                            return null;
                        });
                    }));
                }
                for (Future<?> result : results) {
                    result.get();
                }

                var order = db.order(base.orderId()).orElseThrow();
                assertThat(order.channelUpdateTime()).as("round %d", round).isEqualTo(T0.plusSeconds(20));
                assertThat(order.status()).as("round %d", round).isEqualTo("Shipping");
                assertThat(db.lines(base.orderId()))
                        .as("round %d", round)
                        .extracting(OrderDb.LineRow::quantity, OrderDb.LineRow::cancelledQuantity)
                        .containsExactlyInAnyOrder(tuple(2, 1), tuple(1, 0));
                assertThat(db.history(base.orderId())).as("round %d", round).last()
                        .extracting(OrderDb.HistoryRow::channelStatus)
                        .isEqualTo("SHIPPED");
            }
        }
    }

    // Giao trùng CHỒNG LÊN NHAU: hai consumer cùng áp đúng một bản của một Order mới (consumer cũ chưa biết mình mất
    // partition, consumer mới nhận lại cùng record). Mỗi luồng tự quyết "có thêm lịch sử không" từ Order đọc được;
    // không tuần tự hóa thì cả hai cùng thấy "chưa có" và lịch sử bị nhân đôi, hoặc một luồng nổ DuplicateKeyException
    // trên ràng buộc BR-32 rồi vào DLT. Thí nghiệm 2026-12-10 (case 1, mục Quyết định): bỏ advisory lock thì 34–42/100
    // vòng nhân đôi lịch sử. Claude viết khi kết case 1 (chủ repo chọn không viết test riêng).
    @Test
    void F5_2c_concurrentRedeliveryOfSameEventDoesNotDuplicateHistory() throws Exception {
        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            for (int round = 0; round < ROUNDS; round++) {
                OrderEvent event = OrderEvent.newOrder();
                ChannelOrderSynced record = event.toRecord();

                CyclicBarrier start = new CyclicBarrier(2);
                List<Future<?>> results = new ArrayList<>();
                for (int consumer = 0; consumer < 2; consumer++) {
                    results.add(pool.submit(() -> {
                        start.await();
                        return CurrentWorkspace.callIn(record.workspaceId(), () -> {
                            ingest.apply(record);
                            return null;
                        });
                    }));
                }
                for (Future<?> result : results) {
                    result.get();
                }

                assertThat(db.history(event.orderId())).as("round %d", round).hasSize(1);
                assertThat(db.lines(event.orderId())).as("round %d", round).hasSize(2);
            }
        }
    }
}
