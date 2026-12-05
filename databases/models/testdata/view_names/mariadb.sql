CREATE VIEW `sales.orders_v` AS
SELECT
    `sales.orders`.id AS id,
    `sales.orders`.total AS total
FROM `sales.orders`;
DROP VIEW IF EXISTS `sales.orders_v`;
CREATE VIEW `sales.orders_vv` AS
SELECT
    `sales.orders`.id AS id
FROM `sales.orders`
INNER JOIN `sales.orders_v` ON `sales.orders`.id = `sales.orders_v`.id;
DROP VIEW IF EXISTS `sales.orders_vv`;
CREATE VIEW `sales.orders_raw_v` AS
SELECT 1 AS one;
DROP VIEW IF EXISTS `sales.orders_raw_v`;
-- MariaDB: Materialized view emulated as table `sales.orders_mv`
CREATE TABLE `sales.orders_mv` AS
SELECT
    `sales.orders`.id AS id
FROM `sales.orders`;

CREATE UNIQUE INDEX idx_orders_mv_pk ON `sales.orders_mv` (id);
TRUNCATE TABLE `sales.orders_mv`;
INSERT INTO `sales.orders_mv` SELECT
    `sales.orders`.id AS id
FROM `sales.orders`;
DROP TABLE IF EXISTS `sales.orders_mv`;
-- MariaDB: Materialized view emulated as table `sales.orders_ref_mv`
CREATE TABLE `sales.orders_ref_mv` AS
SELECT
    ov.id AS id
FROM `sales.orders_v` ov
LEFT JOIN `sales.orders_vv` vv ON ov.id = vv.id;
TRUNCATE TABLE `sales.orders_ref_mv`;
INSERT INTO `sales.orders_ref_mv` SELECT
    ov.id AS id
FROM `sales.orders_v` ov
LEFT JOIN `sales.orders_vv` vv ON ov.id = vv.id;
DROP TABLE IF EXISTS `sales.orders_ref_mv`;
CREATE INDEX `orders_mv_total` ON `sales.orders_mv` (`total`);
