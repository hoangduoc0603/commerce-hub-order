package io.github.hoangduoc0603.commercehub.order.application.port.in;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

// Bản của order cho event ChannelOrderSynced (connector → order, topic channel.orders, key orderId).
// Chép theo danh mục event G1 (spec G1, mục "Danh mục event G1"); ADR-0019: không contract chung, consumer tự giữ
// record, bỏ qua trường lạ.
//
// Event mang TRẠNG THÁI ĐẦY ĐỦ của Order tại channelUpdateTime, không mang delta. Version là channelUpdateTime.
//
// Kiểu bọc (Boolean, Long, Integer) thay cho kiểu nguyên thủy có chủ ý: JSON thiếu trường thì giá trị là null, không
// lặng lẽ thành false hay 0. Kiểm hợp lệ (trường nào bắt buộc) là việc của case 1.
public record ChannelOrderSynced(
        // Envelope phẳng (spec G1, mục "Event JSON").
        UUID eventId,
        Instant occurredAt,
        UUID workspaceId,

        UUID orderId,
        UUID shopId,
        // "SHOPEE" | "TIKTOK"
        String marketplace,
        String channelOrderId,
        // Trạng thái gốc của sàn, ví dụ "READY_TO_SHIP".
        String channelStatus,
        // Trạng thái chuẩn hóa (SRS 4.1): PendingPayment, OnHold, ToProcess, ReadyToShip, Shipping, Delivered,
        // Completed, Cancelled. null khi connector không ánh xạ được trạng thái sàn (BR-33).
        String status,
        Boolean cancellationRequested,
        Instant channelCreatedAt,
        // Version của Order theo sàn. Áp khi ≥ bản đang lưu.
        Instant channelUpdateTime,
        // "Poll" | "Backfill"
        String syncSource,
        Boolean cod,
        Long totalAmountMinor,
        String currency,
        // Có thể vắng (sàn chưa trả hoặc đã che). PII: không log (N11).
        Recipient recipient,
        List<Line> lines) {

    public record Recipient(String name, String phone, String addressText) {

        // Không để PII lọt vào log khi ai đó log cả event hay exception có event (N11).
        @Override
        public String toString() {
            return "Recipient[redacted]";
        }
    }

    public record Line(
            UUID orderLineId,
            UUID listingId,
            String channelProductId,
            String channelVariantId,
            String sellerSku,
            String itemName,
            Integer quantity,
            Integer cancelledQuantity,
            Long lineAmountMinor) {
    }
}
