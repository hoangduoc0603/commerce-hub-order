package io.github.hoangduoc0603.commercehub.order.domain;

import io.github.hoangduoc0603.commercehub.order.application.port.in.ChannelOrderSynced;

import java.util.UUID;

// Một dòng của bảng order_line.
public record OrderLine(
    // orderLineId = UUIDv5(orderId, listingId) (ADR-0009).
    UUID id,
    UUID workspaceId,
    UUID orderId,
    UUID listingId,
    String channelProductId,
    // Có thể NULL.
    String channelVariantId,
    // Có thể NULL.
    String sellerSku,
    String itemName,
    int quantity,
    int cancelledQuantity,
    long lineAmountMinor
) {
    public static OrderLine from(ChannelOrderSynced event, ChannelOrderSynced.Line line) {
        return new OrderLine(
            line.orderLineId(),
            event.workspaceId(),
            event.orderId(),
            line.listingId(),
            line.channelProductId(),
            line.channelVariantId(),
            line.sellerSku(),
            line.itemName(),
            line.quantity(),
            line.cancelledQuantity(),
            line.lineAmountMinor()
        );
    }

}
