package io.github.hoangduoc0603.commercehub.order.adapter.out.persistence;

import io.github.hoangduoc0603.commercehub.order.application.port.out.OrderStatusHistoryRepository;
import io.github.hoangduoc0603.commercehub.order.domain.OrderStatusHistory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class JdbcOrderStatusHistoryRepository implements OrderStatusHistoryRepository {
    private final JdbcClient jdbc;

    public JdbcOrderStatusHistoryRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    // id và recorded_at do DB điền.
    @Override
    public int save(OrderStatusHistory history) {
        return jdbc.sql("""
                INSERT INTO order_status_history (
                    workspace_id, order_id, channel_status, status, channel_update_time
                ) VALUES (
                    :workspaceId, :orderId, :channelStatus, :status, :channelUpdateTime
                )
                """)
            .paramSource(new InstantParameterSource(history))
            .update();
    }
}
