package io.github.hoangduoc0603.commercehub.order.adapter.out.persistence;

import io.github.hoangduoc0603.commercehub.order.application.port.out.OrderRepository;
import io.github.hoangduoc0603.commercehub.order.domain.Order;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.util.Optional;
import java.util.UUID;

/**
 * @author duochv on 12/9/26 17:19
 */

@Repository
public class JdbcOrderRepository implements OrderRepository {
    private final JdbcClient jdbc;

    public JdbcOrderRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public Optional<Order> findByWorkspaceIdAndId(UUID workspaceId, UUID orderId) {
        return jdbc.sql("""
                SELECT *
                FROM orders
                WHERE workspace_id = :workspaceId AND id = :orderId FOR UPDATE
                """)
            .param("workspaceId", workspaceId)
            .param("orderId", orderId)
            .query(Order.class)
            .optional();
    }

    @Override
    public int save(Order order) {
        return jdbc.sql("""
                INSERT INTO orders (
                    id, workspace_id, shop_id, marketplace, channel_order_id, channel_status,
                    status, cancellation_requested, channel_created_at, channel_update_time,
                    sync_source, cod, total_amount_minor, currency,
                    recipient_name, recipient_phone, recipient_address_text
                ) VALUES (
                    :id, :workspaceId, :shopId, :marketplace, :channelOrderId, :channelStatus,
                    :status, :cancellationRequested, :channelCreatedAt, :channelUpdateTime,
                    :syncSource, :cod, :totalAmountMinor, :currency,
                    :recipientName, :recipientPhone, :recipientAddressText
                )
                ON CONFLICT (workspace_id, id) DO UPDATE SET
                marketplace = :marketplace,
                channel_status = :channelStatus,
                status = :status,
                cancellation_requested = :cancellationRequested,
                channel_created_at = :channelCreatedAt,
                channel_update_time = :channelUpdateTime,
                sync_source = :syncSource,
                cod = :cod,
                total_amount_minor = :totalAmountMinor,
                currency = :currency,
                recipient_name = :recipientName,
                recipient_phone = :recipientPhone,
                recipient_address_text = :recipientAddressText
                WHERE orders.channel_update_time <= excluded.channel_update_time
                """)
            .paramSource(new InstantParameterSource(order))
            .update();
    }

    @Override
    public void lock(UUID workspaceId, UUID orderId) {
        jdbc.sql("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))")
            .param("key", workspaceId.toString() + orderId.toString())
            .query()
            .singleRow();
    }
}

