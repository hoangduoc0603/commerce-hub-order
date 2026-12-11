package io.github.hoangduoc0603.commercehub.order.application.port.out;

import io.github.hoangduoc0603.commercehub.order.domain.Order;

import java.util.Optional;
import java.util.UUID;

/**
 * @author duochv on 12/9/26 17:05
 */
public interface OrderRepository {
    Optional<Order> findByWorkspaceIdAndId(UUID workspaceId, UUID orderId);
    int save(Order order);
    void lock(UUID workspaceId, UUID orderId);
}
