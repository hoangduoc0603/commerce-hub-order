package io.github.hoangduoc0603.commercehub.order.adapter.out.persistence;

import java.util.List;
import java.util.UUID;

import io.github.hoangduoc0603.commercehub.order.application.port.out.OrderLineRepository;
import io.github.hoangduoc0603.commercehub.order.domain.OrderLine;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class JdbcOrderLineRepository implements OrderLineRepository {
    private final JdbcClient jdbc;

    public JdbcOrderLineRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public int deleteByWorkspaceIdAndOrderId(UUID workspaceId, UUID orderId) {
        return jdbc.sql("""
                DELETE FROM order_line WHERE workspace_id = :workspaceId AND order_id = :orderId
                """)
                .param("workspaceId", workspaceId)
                .param("orderId", orderId)
                .update();
    }

    // Mỗi dòng một câu INSERT. Một Order thường vài dòng nên không cần batch; cùng transaction của nơi gọi.
    @Override
    public int saveAll(List<OrderLine> lines) {
        int inserted = 0;
        for (OrderLine line : lines) {
            inserted += jdbc.sql("""
                    INSERT INTO order_line (
                        id, workspace_id, order_id, listing_id, channel_product_id, channel_variant_id,
                        seller_sku, item_name, quantity, cancelled_quantity, line_amount_minor
                    ) VALUES (
                        :id, :workspaceId, :orderId, :listingId, :channelProductId, :channelVariantId,
                        :sellerSku, :itemName, :quantity, :cancelledQuantity, :lineAmountMinor
                    )
                    """)
                .paramSource(line)
                .update();
        }
        return inserted;
    }
}
