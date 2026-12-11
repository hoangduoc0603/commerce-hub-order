-- Role và database của order cho Testcontainers (case 1), chép mẫu workspace-roles.sql (bỏ role _lookup: order chưa có
-- hàm tra chéo Workspace). Chạy một lần bằng superuser "test" trên database "order".

CREATE ROLE order_owner NOLOGIN;
CREATE ROLE order_migrator LOGIN PASSWORD 'order_migrator_test' CONNECTION LIMIT 2 IN ROLE order_owner;
CREATE ROLE order_app LOGIN PASSWORD 'order_app_test' CONNECTION LIMIT 10;

-- Chờ khóa dòng hoặc bảng tối đa 2 s rồi báo lỗi 55P03 (lock_not_available), thay vì chờ mãi. Đặt theo role vì đi qua
-- PgBouncer transaction: SET trên connection sẽ rơi vào server connection của client khác.
-- Test "lỗi DB tạm thời" dựa vào dòng này: test giữ khóa bảng orders vài giây để consumer nhận lỗi tạm thời.
-- Lab: khai cùng giá trị khi đưa order lên gitops.
ALTER ROLE order_app SET lock_timeout = '2s';

ALTER DATABASE "order" OWNER TO order_owner;
