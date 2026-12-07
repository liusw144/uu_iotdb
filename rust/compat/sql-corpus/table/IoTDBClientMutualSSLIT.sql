DROP DATABASE IF EXISTS client_mtls_table
CREATE DATABASE root.client_mtls_tree
CREATE TIMESERIES root.client_mtls_tree.d1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
INSERT INTO root.client_mtls_tree.d1(time, s1) VALUES (1, 11)
SELECT s1 FROM root.client_mtls_tree.d1
CREATE DATABASE root.client_mtls_pool
CREATE TIMESERIES root.client_mtls_pool.d1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
INSERT INTO root.client_mtls_pool.d1(time, s1) VALUES (1, 22)
SELECT s1 FROM root.client_mtls_pool.d1
CREATE DATABASE IF NOT EXISTS client_mtls_table
USE client_mtls_table
CREATE TABLE IF NOT EXISTS mtls_table (tag1 STRING TAG, value INT32 FIELD)
INSERT INTO mtls_table(time, tag1, value) VALUES (1, 'tag1', 33)
SELECT time, value FROM mtls_table WHERE tag1 = 'tag1'
CREATE DATABASE root.client_mtls_jdbc
CREATE TIMESERIES root.client_mtls_jdbc.d1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
INSERT INTO root.client_mtls_jdbc.d1(time, s1) VALUES (1, 44)
SELECT s1 FROM root.client_mtls_jdbc.d1
