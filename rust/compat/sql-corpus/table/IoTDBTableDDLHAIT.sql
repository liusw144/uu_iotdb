CREATE DATABASE test_table_ddl_ha
USE test_table_ddl_ha
CREATE TABLE table_ddl_ha (dev STRING TAG, s1 INT32 FIELD)
INSERT INTO table_ddl_ha(time, dev, s1) VALUES(1, 'dev01', 1), (2, 'dev02', 2), (3, 'dev03', 3)
CREATE TABLE TABLE1 (dev STRING TAG, s1 INT32 FIELD)
INSERT INTO TABLE1 (time, dev, s1) VALUES(1, 'dev01', 1), (2, 'dev02', 2), (3, 'dev03', 3)
CREATE TABLE SOURCE_TABLE (dev STRING TAG, s1 INT32 FIELD, s4 INT32 FIELD)
INSERT INTO SOURCE_TABLE (time, dev, s1) VALUES(1, 'dev01', 1), (2, 'dev02', 2), (3, 'dev03', 3)
SET SYSTEM TO READONLY ON LOCAL
CREATE TABLE table_ddl_ha_created_after_down (region STRING TAG, temperature FLOAT FIELD)
CREATE TABLE must succeed with one DataNode down
ALTER TABLE table_ddl_ha ADD COLUMN s2 INT32 FIELD
ALTER TABLE table_ddl_ha ALTER COLUMN s2 SET DATA TYPE INT64
ALTER COLUMN TYPE must succeed with one DataNode down
ALTER TABLE table_ddl_ha SET PROPERTIES ttl = 864000
ALTER TABLE TTL must succeed with one DataNode down
ALTER TABLE table_ddl_ha SET PROPERTIES ttl = 'INF'
ALTER TABLE TTL reset must succeed with one DataNode down
DELETE DEVICES FROM table_ddl_ha WHERE dev = 'dev02'
DELETE DEVICES must succeed with one DataNode down
DROP TABLE table_ddl_ha
DROP TABLE must succeed with one DataNode down
DROP DATABASE test_table_ddl_ha
DROP DATABASE must succeed with one DataNode down
SET SQL_DIALECT=tree
DELETE TIMESERIES must delete the tree model device with one DataNode down
SHOW TABLES
DESCRIBE table_ddl_ha
SHOW TABLES
SHOW DATABASES
