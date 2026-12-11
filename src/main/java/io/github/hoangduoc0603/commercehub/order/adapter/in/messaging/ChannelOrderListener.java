package io.github.hoangduoc0603.commercehub.order.adapter.in.messaging;

import io.github.hoangduoc0603.commercehub.order.application.CurrentWorkspace;
import io.github.hoangduoc0603.commercehub.order.application.exception.WorkspaceMissingException;
import io.github.hoangduoc0603.commercehub.order.application.port.in.ChannelOrderSynced;
import io.github.hoangduoc0603.commercehub.order.application.port.in.OrderIngest;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

// Consumer channel.orders. Group "order" (cấu hình ở application.yaml), nên DLT là channel.orders.order-dlt
// (spec G1: <topic>.<group>-dlt).
//
// Khung tối thiểu do Claude dựng: deserialize (cấu hình), gắn Workspace của event, gọi cổng. Phân loại lỗi, retry,
// DLT là phần của case 1; chủ repo được sửa file này.
@Component
class ChannelOrderListener {

    static final String TOPIC = "channel.orders";

    private final OrderIngest ingest;

    ChannelOrderListener(OrderIngest ingest) {
        this.ingest = ingest;
    }

    @KafkaListener(topics = TOPIC)
    void on(ChannelOrderSynced event) {
        if (StringUtils.isEmpty(event.workspaceId())) {
            throw new WorkspaceMissingException("Order " + event.orderId() + " has missing workspaceId");
        }

        // Workspace lấy từ event, không từ header Kafka: event là nguồn sự thật duy nhất (spec G1, "Hook RLS").
        CurrentWorkspace.callIn(event.workspaceId(), () -> {
            ingest.apply(event);
            return null;
        });
    }
}
