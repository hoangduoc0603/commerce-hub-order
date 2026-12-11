package io.github.hoangduoc0603.commercehub.order;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import io.github.hoangduoc0603.commercehub.order.application.port.in.ChannelOrderSynced;
import tools.jackson.databind.json.JsonMapper;

// Dựng JSON ChannelOrderSynced như connector sẽ gửi (spec G1, "Danh mục event G1"). Mỗi lần sửa trả bản sao mới.
final class OrderEvent {

    private static final JsonMapper JSON = JsonMapper.builder().build();
    static final Instant T0 = Instant.parse("2026-12-09T03:00:00Z");

    private final Map<String, Object> fields;

    private OrderEvent(Map<String, Object> fields) {
        this.fields = fields;
    }

    // Đơn Shopee mới, hai dòng, trạng thái READY_TO_SHIP → ToProcess, channelUpdateTime = T0.
    static OrderEvent newOrder() {
        UUID orderId = UUID.randomUUID();
        Map<String, Object> f = new LinkedHashMap<>();
        f.put("eventId", UUID.randomUUID().toString());
        f.put("occurredAt", T0.plusMillis(300).toString());
        f.put("workspaceId", UUID.randomUUID().toString());
        f.put("orderId", orderId.toString());
        f.put("shopId", UUID.randomUUID().toString());
        f.put("marketplace", "SHOPEE");
        f.put("channelOrderId", "2612" + Long.toUnsignedString(orderId.getLeastSignificantBits(), 36).toUpperCase());
        f.put("channelStatus", "READY_TO_SHIP");
        f.put("status", "ToProcess");
        f.put("cancellationRequested", false);
        f.put("channelCreatedAt", T0.minusSeconds(3600).toString());
        f.put("channelUpdateTime", T0.toString());
        f.put("syncSource", "Poll");
        f.put("cod", true);
        f.put("totalAmountMinor", 350_000L);
        f.put("currency", "VND");
        f.put("recipient", new LinkedHashMap<>(Map.of(
                "name", "Nguyễn Văn A", "phone", "0900000000", "addressText", "1 Lê Lợi, Quận 1, TP.HCM")));
        f.put("lines", new ArrayList<>(List.of(
                line(orderId, "ao-thun", 2, 0, 200_000L),
                line(orderId, "non", 1, 0, 150_000L))));
        return new OrderEvent(f);
    }

    static Map<String, Object> line(UUID orderId, String product, int quantity, int cancelled, long amountMinor) {
        Map<String, Object> l = new LinkedHashMap<>();
        // ID tất định theo (orderId, product): hai bản của cùng Order có cùng orderLineId như ADR-0009.
        UUID lineId = UUID.nameUUIDFromBytes((orderId + ":" + product).getBytes());
        l.put("orderLineId", lineId.toString());
        l.put("listingId", UUID.nameUUIDFromBytes(product.getBytes()).toString());
        l.put("channelProductId", "P-" + product);
        l.put("channelVariantId", "V-" + product);
        l.put("sellerSku", product.toUpperCase());
        l.put("itemName", product);
        l.put("quantity", quantity);
        l.put("cancelledQuantity", cancelled);
        l.put("lineAmountMinor", amountMinor);
        return l;
    }

    UUID orderId() {
        return UUID.fromString((String) fields.get("orderId"));
    }

    UUID workspaceId() {
        return UUID.fromString((String) fields.get("workspaceId"));
    }

    Instant channelUpdateTime() {
        return Instant.parse((String) fields.get("channelUpdateTime"));
    }

    // Bản mới hơn (hoặc cũ hơn) của cùng Order: eventId mới, channelUpdateTime = t.
    OrderEvent at(Instant t) {
        return with("channelUpdateTime", t.toString())
                .with("occurredAt", t.plusMillis(300).toString())
                .with("eventId", UUID.randomUUID().toString());
    }

    OrderEvent status(String channelStatus, String status) {
        return with("channelStatus", channelStatus).with("status", status);
    }

    // Thay toàn bộ dòng đơn. Dùng line(orderId(), ...) để giữ orderLineId tất định.
    @SafeVarargs
    final OrderEvent lines(Map<String, Object>... lines) {
        return with("lines", new ArrayList<>(List.of(lines)));
    }

    OrderEvent with(String field, Object value) {
        Map<String, Object> copy = deepCopy();
        copy.put(field, value);
        return new OrderEvent(copy);
    }

    OrderEvent without(String field) {
        Map<String, Object> copy = deepCopy();
        copy.remove(field);
        return new OrderEvent(copy);
    }

    String json() {
        return JSON.writeValueAsString(fields);
    }

    // Cùng đường đọc JSON như consumer (Jackson, bỏ qua trường lạ), cho test gọi thẳng cổng OrderIngest.
    ChannelOrderSynced toRecord() {
        return JSON.readValue(json(), ChannelOrderSynced.class);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> deepCopy() {
        return JSON.readValue(json(), LinkedHashMap.class);
    }
}
