package io.github.hoangduoc0603.commercehub.order;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

// Đọc kết quả trực tiếp trong PostgreSQL bằng superuser (bỏ qua RLS). Chỉ cho test.
final class OrderDb {

    private final String url;
    private final String user;
    private final String password;
    private final JdbcClient jdbc;

    OrderDb(String url, String user, String password) {
        this.url = url;
        this.user = user;
        this.password = password;
        this.jdbc = JdbcClient.create(new DriverManagerDataSource(url, user, password));
    }

    record OrderRow(UUID workspaceId, String channelStatus, String status, Instant channelUpdateTime,
                    boolean cancellationRequested, long totalAmountMinor, String recipientName) {
    }

    record LineRow(UUID id, int quantity, int cancelledQuantity) {
    }

    record HistoryRow(String channelStatus, String status, Instant channelUpdateTime) {
    }

    Optional<OrderRow> order(UUID orderId) {
        return jdbc.sql("""
                        select workspace_id, channel_status, status, channel_update_time, cancellation_requested,
                               total_amount_minor, recipient_name
                        from orders where id = ?""")
                .param(orderId)
                .query((rs, n) -> new OrderRow(
                        rs.getObject("workspace_id", UUID.class),
                        rs.getString("channel_status"),
                        rs.getString("status"),
                        rs.getObject("channel_update_time", OffsetDateTime.class).toInstant(),
                        rs.getBoolean("cancellation_requested"),
                        rs.getLong("total_amount_minor"),
                        rs.getString("recipient_name")))
                .optional();
    }

    // Sắp theo id để so sánh ổn định.
    List<LineRow> lines(UUID orderId) {
        return jdbc.sql("select id, quantity, cancelled_quantity from order_line where order_id = ? order by id")
                .param(orderId)
                .query((rs, n) -> new LineRow(
                        rs.getObject("id", UUID.class), rs.getInt("quantity"), rs.getInt("cancelled_quantity")))
                .list();
    }

    // Theo thứ tự ghi.
    List<HistoryRow> history(UUID orderId) {
        return jdbc.sql("""
                        select channel_status, status, channel_update_time
                        from order_status_history where order_id = ? order by id""")
                .param(orderId)
                .query((rs, n) -> new HistoryRow(
                        rs.getString("channel_status"),
                        rs.getString("status"),
                        rs.getObject("channel_update_time", OffsetDateTime.class).toInstant()))
                .list();
    }

    // Giữ khóa ACCESS EXCLUSIVE trên bảng orders tới khi close(): mọi câu đọc, ghi của order_app vào orders phải chờ,
    // quá lock_timeout (2 s, order-roles.sql) thì nhận lỗi 55P03. Giả lập lỗi DB tạm thời (tranh chấp khóa, failover).
    AutoCloseable lockOrdersTable() throws SQLException {
        Connection connection = DriverManager.getConnection(url, user, password);
        connection.setAutoCommit(false);
        try (var statement = connection.createStatement()) {
            statement.execute("lock table orders in access exclusive mode");
        }
        return () -> {
            try (connection) {
                connection.commit();
            }
        };
    }
}
