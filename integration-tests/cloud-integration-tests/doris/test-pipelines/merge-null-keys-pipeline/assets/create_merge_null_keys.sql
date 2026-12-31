/* @bruin
name: bruin_test.create_merge_null_keys
type: doris.sql
@bruin */

DROP TABLE IF EXISTS `bruin_test`.`merge_null_keys`;
CREATE TABLE `bruin_test`.`merge_null_keys` (
  `id` INT NULL,
  `region` INT NULL,
  `amount` INT,
  `merge_count` INT
)
UNIQUE KEY(`id`, `region`)
DISTRIBUTED BY HASH(`id`) BUCKETS 1
PROPERTIES ("replication_num" = "1");
