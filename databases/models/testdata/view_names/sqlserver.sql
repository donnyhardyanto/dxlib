CREATE VIEW sales.orders_v AS
SELECT
    sales.orders.id AS id,
    sales.orders.total AS total
FROM sales.orders;
IF OBJECT_ID('sales.orders_v', 'V') IS NOT NULL DROP VIEW sales.orders_v;
CREATE VIEW sales.orders_vv AS
SELECT
    sales.orders.id AS id
FROM sales.orders
INNER JOIN sales.orders_v ON sales.orders.id = sales.orders_v.id;
IF OBJECT_ID('sales.orders_vv', 'V') IS NOT NULL DROP VIEW sales.orders_vv;
CREATE VIEW sales.orders_raw_v AS
SELECT 1 AS one;
IF OBJECT_ID('sales.orders_raw_v', 'V') IS NOT NULL DROP VIEW sales.orders_raw_v;
-- SQL Server: Create indexed view sales.orders_mv
CREATE VIEW sales.orders_mv WITH SCHEMABINDING AS
SELECT
    sales.orders.id AS id
FROM sales.orders;

CREATE UNIQUE CLUSTERED INDEX idx_orders_mv_pk ON sales.orders_mv (id);
-- Refresh materialized view sales.orders_mv
IF OBJECT_ID('sales.orders_mv', 'V') IS NOT NULL DROP VIEW sales.orders_mv;
-- SQL Server: Create indexed view sales.orders_ref_mv
CREATE VIEW sales.orders_ref_mv WITH SCHEMABINDING AS
SELECT
    ov.id AS id
FROM sales.orders_v ov
LEFT JOIN sales.orders_vv vv ON ov.id = vv.id;
-- Refresh materialized view sales.orders_ref_mv
IF OBJECT_ID('sales.orders_ref_mv', 'V') IS NOT NULL DROP VIEW sales.orders_ref_mv;
CREATE NONCLUSTERED INDEX [orders_mv_total] ON sales.orders_mv ([total]);
