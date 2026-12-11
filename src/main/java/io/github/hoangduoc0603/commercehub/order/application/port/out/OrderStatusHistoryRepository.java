package io.github.hoangduoc0603.commercehub.order.application.port.out;

import io.github.hoangduoc0603.commercehub.order.domain.OrderStatusHistory;

public interface OrderStatusHistoryRepository {
    int save(OrderStatusHistory history);
}
