DROP DATABASE IF EXISTS client_ssl_table
CREATE DATABASE root.client_ssl_tree
CREATE TIMESERIES root.client_ssl_tree.d1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
INSERT INTO root.client_ssl_tree.d1(time, s1) VALUES (1, 11)
SELECT s1 FROM root.client_ssl_tree.d1
CREATE DATABASE IF NOT EXISTS client_ssl_table
USE client_ssl_table
CREATE TABLE IF NOT EXISTS ssl_table (tag1 STRING TAG, value INT32 FIELD)
INSERT INTO ssl_table(time, tag1, value) VALUES (1, 'tag1', 22)
SELECT time, value FROM ssl_table WHERE tag1 = 'tag1'
CREATE DATABASE root.client_ssl_jdbc
CREATE TIMESERIES root.client_ssl_jdbc.d1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
INSERT INTO root.client_ssl_jdbc.d1(time, s1) VALUES (1, 33)
SELECT s1 FROM root.client_ssl_jdbc.d1
