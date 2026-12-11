package io.github.hoangduoc0603.commercehub.order.application.port.out;

import java.util.List;
import java.util.UUID;

import io.github.hoangduoc0603.commercehub.order.domain.OrderLine;

public interface OrderLineRepository {
    int deleteByWorkspaceIdAndOrderId(UUID workspaceId, UUID orderId);

    // Chèn mọi dòng; trả tổng số dòng đã chèn.
    int saveAll(List<OrderLine> lines);
}
