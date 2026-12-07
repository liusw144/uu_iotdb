CREATE DATABASE iotdb_local_log_it
USE iotdb_local_log_it
CREATE TABLE readings (device_id STRING TAG, temperature DOUBLE FIELD)
CREATE TABLE vehicle (device_id STRING TAG, s1 INT32 FIELD)
INSERT INTO readings(time, device_id, temperature) VALUES (1000, 'd1', 25.5)
INSERT INTO vehicle(time, device_id, s1) VALUES (1, 'd0', 1), (2, 'd0', 2), (3, 'd0', 3)
FLUSH
SELECT iotdb_local_log_scalar(device_id) AS log_ok FROM readings WHERE device_id = 'd1'
SELECT iotdb_local_log_udaf(s1) AS row_count FROM vehicle
SELECT * FROM iotdb_local_log_split('a,b')
