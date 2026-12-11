-- Case 1 (docs/cases/01-consumer-idempotent.md): bảng nhận ChannelOrderSynced (F5.2c, BR-32, BR-33).
-- Khung do Claude dựng; chủ repo được thêm cột, index, constraint nếu thiết kế cần (thêm migration mới, không sửa file
-- này sau khi đã commit).
-- Chạy bằng order_migrator sau SET ROLE order_owner. Mọi bảng có workspace_id, RLS bật và FORCE (ADR-0010).
--
-- Tên bảng "orders", không phải "order" như spec G1: ORDER là từ khóa SQL, phải đặt trong nháy kép ở mọi câu.

-- order_app chỉ có DML trên bảng do order_owner tạo trong schema public.
ALTER DEFAULT PRIVILEGES FOR ROLE order_owner IN SCHEMA public
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO order_app;
ALTER DEFAULT PRIVILEGES FOR ROLE order_owner IN SCHEMA public
    GRANT USAGE, SELECT ON SEQUENCES TO order_app;

CREATE TABLE orders (
    -- orderId = UUIDv5(shopId, mã đơn sàn), connector tính (ADR-0009).
    id                     uuid        NOT NULL,
    workspace_id           uuid        NOT NULL,
    shop_id                uuid        NOT NULL,
    marketplace            text        NOT NULL,
    channel_order_id       text        NOT NULL,
    -- Trạng thái gốc của sàn, luôn là bản mới nhất đã áp (BR-33: lưu cả khi không ánh xạ được).
    channel_status         text        NOT NULL,
    -- Trạng thái chuẩn hóa (SRS 4.1). NULL: chưa từng biết (lần đầu gặp đã là trạng thái lạ, BR-33).
    status                 text,
    cancellation_requested boolean     NOT NULL,
    channel_created_at     timestamptz NOT NULL,
    -- Version theo sàn của bản đang lưu.
    channel_update_time    timestamptz NOT NULL,
    sync_source            text        NOT NULL,
    cod                    boolean     NOT NULL,
    total_amount_minor     bigint      NOT NULL,
    currency               text        NOT NULL,
    -- PII (N11). Có thể vắng.
    recipient_name         text,
    recipient_phone        text,
    recipient_address_text text,
    created_at             timestamptz NOT NULL DEFAULT now(),
    updated_at             timestamptz NOT NULL DEFAULT now(),
    -- Khóa chính ghép, để FK ghép của bảng con tham chiếu thẳng vào nó (không cần thêm UNIQUE (workspace_id, id)).
    CONSTRAINT orders_pkey PRIMARY KEY (workspace_id, id),
    -- BR-32: Order định danh theo (Shop, mã đơn sàn).
    CONSTRAINT orders_shop_channel_order_key UNIQUE (workspace_id, shop_id, channel_order_id),
    CONSTRAINT orders_status_check CHECK (status IN ('PendingPayment', 'OnHold', 'ToProcess', 'ReadyToShip',
                                                     'Shipping', 'Delivered', 'Completed', 'Cancelled'))
);
ALTER TABLE orders ENABLE ROW LEVEL SECURITY;
ALTER TABLE orders FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON orders FOR ALL
    USING (workspace_id = nullif(current_setting('app.workspace_id', true), '')::uuid)
    WITH CHECK (workspace_id = nullif(current_setting('app.workspace_id', true), '')::uuid);

CREATE TABLE order_line (
    -- orderLineId = UUIDv5(orderId, listingId) (ADR-0009).
    id                 uuid    PRIMARY KEY,
    workspace_id       uuid    NOT NULL,
    order_id           uuid    NOT NULL,
    listing_id         uuid    NOT NULL,
    channel_product_id text    NOT NULL,
    channel_variant_id text,
    seller_sku         text,
    item_name          text    NOT NULL,
    quantity           integer NOT NULL,
    cancelled_quantity integer NOT NULL,
    line_amount_minor  bigint  NOT NULL,
    -- FK ghép: PostgreSQL kiểm FK bỏ qua RLS (cùng lý do như member_role ở workspace).
    CONSTRAINT order_line_order_fkey FOREIGN KEY (workspace_id, order_id) REFERENCES orders (workspace_id, id),
    CONSTRAINT order_line_quantity_check CHECK (quantity > 0 AND cancelled_quantity BETWEEN 0 AND quantity)
);
CREATE INDEX order_line_order_idx ON order_line (workspace_id, order_id);
ALTER TABLE order_line ENABLE ROW LEVEL SECURITY;
ALTER TABLE order_line FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON order_line FOR ALL
    USING (workspace_id = nullif(current_setting('app.workspace_id', true), '')::uuid)
    WITH CHECK (workspace_id = nullif(current_setting('app.workspace_id', true), '')::uuid);

-- Một dòng mỗi lần trạng thái gốc của sàn ĐỔI (F5.2c: lịch sử trạng thái gốc và chuẩn hóa). Bản giao lại cùng trạng
-- thái không thêm dòng.
CREATE TABLE order_status_history (
    id                  bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    workspace_id        uuid        NOT NULL,
    order_id            uuid        NOT NULL,
    channel_status      text        NOT NULL,
    -- Trạng thái chuẩn hóa SAU khi áp event này (BR-33: trạng thái lạ thì giữ giá trị cũ).
    status              text,
    channel_update_time timestamptz NOT NULL,
    recorded_at         timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT order_status_history_order_fkey
        FOREIGN KEY (workspace_id, order_id) REFERENCES orders (workspace_id, id)
);
CREATE INDEX order_status_history_order_idx ON order_status_history (workspace_id, order_id, channel_update_time);
ALTER TABLE order_status_history ENABLE ROW LEVEL SECURITY;
ALTER TABLE order_status_history FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON order_status_history FOR ALL
    USING (workspace_id = nullif(current_setting('app.workspace_id', true), '')::uuid)
    WITH CHECK (workspace_id = nullif(current_setting('app.workspace_id', true), '')::uuid);
