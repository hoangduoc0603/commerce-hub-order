package io.github.hoangduoc0603.commercehub.order.domain;

import io.github.hoangduoc0603.commercehub.order.application.port.in.ChannelOrderSynced;

import java.time.Instant;
import java.util.UUID;

// Một dòng của bảng order_status_history. Không có id (GENERATED ALWAYS AS IDENTITY) và recorded_at (DEFAULT now()):
// DB tự điền khi chèn.
public record OrderStatusHistory(
    UUID workspaceId,
    UUID orderId,
    String channelStatus,
    // Trạng thái chuẩn hóa SAU khi áp event; có thể NULL (BR-33).
    String status,
    Instant channelUpdateTime
) {
    public static OrderStatusHistory from(Order order) {
        return new OrderStatusHistory(
            order.workspaceId(),
            order.id(),
            order.channelStatus(),
            order.status(),
            order.channelUpdateTime()
        );
    }

}
