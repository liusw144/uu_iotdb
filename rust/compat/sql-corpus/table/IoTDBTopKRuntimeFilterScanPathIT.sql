SELECT * FROM table1 ORDER BY time DESC LIMIT 2
SELECT * FROM table1 ORDER BY time ASC LIMIT 2
SELECT * FROM table1 ORDER BY time DESC LIMIT 2
SELECT * FROM table1 ORDER BY time ASC LIMIT 2
CREATE DATABASE root.db_topk_rf
CREATE TIMESERIES root.db_topk_rf.d1.s1 WITH DATATYPE=INT32, ENCODING=RLE
CREATE TIMESERIES root.db_topk_rf.d2.s1 WITH DATATYPE=INT32, ENCODING=RLE
CREATE TIMESERIES root.db_topk_rf.d3.s1 WITH DATATYPE=INT32, ENCODING=RLE
INSERT INTO root.db_topk_rf.d1(timestamp,s1) VALUES(10, 1), (20, 11), (30, 111)
INSERT INTO root.db_topk_rf.d2(timestamp,s1) VALUES(11, 2), (21, 22), (31, 222)
INSERT INTO root.db_topk_rf.d3(timestamp,s1) VALUES(12, 3), (22, 33), (32, 333)
CREATE DATABASE db_topk_rf_view
USE db_topk_rf_view
CREATE VIEW table1(device_id STRING TAG, s1 INT32 FIELD) AS root.db_topk_rf.**
CREATE DATABASE db_topk_rf_table
USE db_topk_rf_table
CREATE TABLE table1(device_id STRING TAG, s1 INT32 FIELD)
INSERT INTO table1(time, device_id, s1) VALUES (10, 'd1', 1), (20, 'd1', 11), (30, 'd1', 111)
INSERT INTO table1(time, device_id, s1) VALUES (11, 'd2', 2), (21, 'd2', 22), (31, 'd2', 222)
INSERT INTO table1(time, device_id, s1) VALUES (12, 'd3', 3), (22, 'd3', 33), (32, 'd3', 333)
CREATE DATABASE db_topk_rf_read_tsfile
