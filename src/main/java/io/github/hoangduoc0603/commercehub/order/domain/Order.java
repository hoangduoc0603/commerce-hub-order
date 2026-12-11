package io.github.hoangduoc0603.commercehub.order.domain;

import io.github.hoangduoc0603.commercehub.order.application.port.in.ChannelOrderSynced;

import java.time.Instant;
import java.util.UUID;

/**
 * @author duochv on 12/9/26 17:12
 */
// Một dòng của bảng orders. Cột NOT NULL dùng kiểu nguyên thủy; cột cho phép NULL dùng kiểu tham chiếu.
// Không có created_at, updated_at: DB tự điền (DEFAULT now()).
public record Order(
    UUID id,
    UUID workspaceId,
    UUID shopId,
    String marketplace,
    String channelOrderId,
    String channelStatus,
    // NULL khi lần đầu gặp đã là trạng thái lạ (BR-33).
    String status,
    boolean cancellationRequested,
    Instant channelCreatedAt,
    // Version của Order theo sàn.
    Instant channelUpdateTime,
    String syncSource,
    boolean cod,
    long totalAmountMinor,
    String currency,
    // PII (N11), có thể NULL. Không để record này lọt vào log nguyên vẹn (xem toString).
    String recipientName,
    String recipientPhone,
    String recipientAddressText
) {

    public static Order from(ChannelOrderSynced channelOrderSynced) {
        return new Order(
                channelOrderSynced.orderId(),
                channelOrderSynced.workspaceId(),
                channelOrderSynced.shopId(),
                channelOrderSynced.marketplace(),
                channelOrderSynced.channelOrderId(),
                channelOrderSynced.channelStatus(),
                channelOrderSynced.status(),
                Boolean.TRUE.equals(channelOrderSynced.cancellationRequested()),
                channelOrderSynced.channelCreatedAt(),
                channelOrderSynced.channelUpdateTime(),
                channelOrderSynced.syncSource(),
                Boolean.TRUE.equals(channelOrderSynced.cod()),
                Long.valueOf(channelOrderSynced.totalAmountMinor()),
                channelOrderSynced.currency(),
                channelOrderSynced.recipient() != null ? channelOrderSynced.recipient().name() : null,
                channelOrderSynced.recipient() != null ? channelOrderSynced.recipient().phone() : null,
                channelOrderSynced.recipient() != null ? channelOrderSynced.recipient().addressText() : null
        );
    }

    public Order withStatus(String status) {
        return new Order(id, workspaceId, shopId, marketplace, channelOrderId, channelStatus, status, cancellationRequested, channelCreatedAt, channelUpdateTime, syncSource, cod, totalAmountMinor, currency, recipientName, recipientPhone, recipientAddressText);
    }

    @Override
    public String toString() {
        return "Order[id=%s, workspaceId=%s, channelStatus=%s, status=%s, channelUpdateTime=%s, recipient=redacted]"
                .formatted(id, workspaceId, channelStatus, status, channelUpdateTime);
    }
}
