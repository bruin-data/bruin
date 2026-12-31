/* @bruin
name: bruin_test.create_merge_null_keys_no_update
type: doris.sql
@bruin */

DROP TABLE IF EXISTS `bruin_test`.`merge_null_keys_no_update`;
CREATE TABLE `bruin_test`.`merge_null_keys_no_update` (
  `id` INT NULL,
  `region` INT NULL,
  `amount` INT
)
UNIQUE KEY(`id`, `region`)
DISTRIBUTED BY HASH(`id`) BUCKETS 1
PROPERTIES ("replication_num" = "1");
INSERT INTO `bruin_test`.`merge_null_keys_no_update` VALUES (1, NULL, 100), (1, 2, 90);
