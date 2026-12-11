package io.github.hoangduoc0603.commercehub.order.application;

import io.github.hoangduoc0603.commercehub.order.application.exception.ChannelUpdateTimeMissingException;
import io.github.hoangduoc0603.commercehub.order.application.exception.InvalidQualityException;
import io.github.hoangduoc0603.commercehub.order.application.port.in.ChannelOrderSynced;
import io.github.hoangduoc0603.commercehub.order.application.port.in.OrderIngest;
import io.github.hoangduoc0603.commercehub.order.application.port.out.OrderLineRepository;
import io.github.hoangduoc0603.commercehub.order.application.port.out.OrderRepository;
import io.github.hoangduoc0603.commercehub.order.application.port.out.OrderStatusHistoryRepository;
import io.github.hoangduoc0603.commercehub.order.domain.Order;
import io.github.hoangduoc0603.commercehub.order.domain.OrderLine;
import io.github.hoangduoc0603.commercehub.order.domain.OrderStatusHistory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.util.StringUtils;

import java.util.List;
import java.util.Optional;

// PHẦN LÕI CASE 1 — chủ repo viết (docs/cases/01-consumer-idempotent.md).
// Được tự do đổi chữ ký bên trong, thêm port out, repository JdbcClient, @Transactional... miễn giữ cổng OrderIngest.
@Service
class OrderIngestService implements OrderIngest {
    private static final Logger log = LoggerFactory.getLogger(OrderIngestService.class);
    private OrderRepository orders;
    private OrderLineRepository orderLines;
    private OrderStatusHistoryRepository orderStatusHistories;

    public OrderIngestService(OrderRepository orders, OrderLineRepository orderLines, OrderStatusHistoryRepository orderStatusHistories) {
        this.orders = orders;
        this.orderLines = orderLines;
        this.orderStatusHistories = orderStatusHistories;
    }

    @Override
    @Transactional
    public void apply(ChannelOrderSynced event) {
        if (event.channelUpdateTime() == null) {
            throw new ChannelUpdateTimeMissingException("Channel update time is missing for order " + event.orderId());
        }

        orders.lock(event.workspaceId(), event.orderId());

        Optional<Order> opOrder = orders.findByWorkspaceIdAndId(event.workspaceId(), event.orderId());
        if (opOrder.isPresent() && event.channelUpdateTime().isBefore(opOrder.get().channelUpdateTime())) {
            // order đã tồn tại và mới hơn hoặc bằng event, bỏ qua.
            log.info("Ignoring event {} because it's older than the existing order {}", event, opOrder.get());
            return;
        }
        Order order = opOrder.orElse(null);

        boolean isInvalidQuantity = event.lines().stream().anyMatch(line -> line.quantity() == null || line.quantity() < 0);
        if (isInvalidQuantity) {
            throw new InvalidQualityException("Order " + event.orderId() + " has invalid quantity in lines");
        }

        // order chưa tồn tại hoặc event mới hơn, ghi đè.
        Order updatedOrder = Order.from(event);
        if (updatedOrder.status() == null && order != null) {
            updatedOrder = updatedOrder.withStatus(order.status());
        }
        // Điều kiện WHERE của ON CONFLICT (cơ chế chính, chủ repo chốt 2026-12-10) từ chối bản cũ hơn bản đang lưu:
        // save trả 0 dòng. Khi đó KHÔNG đụng order_line, order_status_history, để ba bảng cùng theo một quyết định.
        // (Claude sửa theo yêu cầu của chủ repo, case 1.)
        if (orders.save(updatedOrder) == 0) {
            log.info("Ignoring event {} because a newer version of order {} is already stored",
                    event.eventId(), event.orderId());
            return;
        }

        // order lines
        List<OrderLine> lines = event.lines().stream()
                .map(line -> OrderLine.from(event, line))
                .toList();
        orderLines.deleteByWorkspaceIdAndOrderId(event.workspaceId(), event.orderId());
        orderLines.saveAll(lines);

        // order status history
        if (order == null || !updatedOrder.channelStatus().equals(order.channelStatus())) {
            OrderStatusHistory history = OrderStatusHistory.from(updatedOrder);
            orderStatusHistories.save(history);
        }
    }
}
