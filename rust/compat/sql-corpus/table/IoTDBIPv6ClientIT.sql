CREATE DATABASE root.ipv6_client
CREATE TIMESERIES root.ipv6_client.d1.s1 INT64
INSERT INTO root.ipv6_client.d1(time, s1) VALUES (1, 100)
SELECT s1 FROM root.ipv6_client.d1
SELECT s1 FROM root.ipv6_client.d1
SELECT s1 FROM root.ipv6_client.d1
CREATE DATABASE IF NOT EXISTS ipv6_table
USE ipv6_table
CREATE TABLE table1(tag1 STRING TAG, s1 INT64 FIELD)
INSERT INTO table1(time, tag1, s1) VALUES (1, 'd1', 200)
SELECT time, s1 FROM table1 WHERE tag1 = 'd1'
