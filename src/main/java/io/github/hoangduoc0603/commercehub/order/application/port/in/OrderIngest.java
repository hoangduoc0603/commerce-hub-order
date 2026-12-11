package io.github.hoangduoc0603.commercehub.order.application.port.in;

// Cổng vào của việc nhập đơn (F5.2c). Listener Kafka gọi cổng này; test tranh chấp cũng gọi thẳng cổng này để giả lập
// hai consumer cùng xử lý một Order (bản giao lại sau rebalance).
//
// Nơi gọi đã khai Workspace bằng CurrentWorkspace.callIn(event.workspaceId(), ...).
public interface OrderIngest {

    void apply(ChannelOrderSynced event);
}
