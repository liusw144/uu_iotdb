CREATE DATABASE iotdb_local_it
USE iotdb_local_it
CREATE TABLE readings (device_id STRING TAG, temperature DOUBLE FIELD)
CREATE TABLE device_info (device_id STRING TAG, device_name STRING FIELD)
CREATE TABLE device_limits (device_id STRING TAG, max_temp DOUBLE FIELD)
CREATE TABLE secret_table (device_id STRING TAG, secret STRING FIELD)
CREATE TABLE vehicle (device_id STRING TAG, s1 INT32 FIELD, s2 INT64 FIELD)
CREATE TABLE probe_table (device_id STRING TAG, value DOUBLE FIELD)
INSERT INTO device_info(time, device_id, device_name) VALUES (1, 'd1', '一号车间温度传感器'), (1, 'd2', '二号车间温度传感器')
INSERT INTO device_limits(time, device_id, max_temp) VALUES (1, 'd1', 30.0), (1, 'd2', 35.0)
INSERT INTO readings(time, device_id, temperature) VALUES (1000, 'd1', 25.5), (1001, 'd2', 32.0), (1002, 'd3', 20.0)
INSERT INTO secret_table(time, device_id, secret) VALUES (1, 'd1', 'top-secret')
INSERT INTO probe_table(time, device_id, value) VALUES (1, 'seed', 1.0)
INSERT INTO vehicle(time, device_id, s1, s2) VALUES (1, 'd0', 1, 1)
INSERT INTO vehicle(time, device_id, s1, s2) VALUES (2, 'd0', null, 2)
INSERT INTO vehicle(time, device_id, s1, s2) VALUES (3, 'd0', 3, 3)
INSERT INTO vehicle(time, device_id, s1) VALUES (5, 'd0', 4)
FLUSH
CLEAR ATTRIBUTE CACHE
SELECT time, contain_null(s1, s2) AS contain_null, contain_null(s1) AS s1_null FROM vehicle
SELECT time, all_sum(s1, s2) AS s12 FROM vehicle
SELECT device_id, my_avg(s1) AS avg_s1 FROM vehicle GROUP BY device_id
select * from my_split('a,b,c')
select * from my_repeat((select time, device_id, s1 from vehicle), 2) order by time
SELECT time, device_id, device_name(device_id) AS name, temperature FROM readings ORDER BY time
SELECT time, device_id, temperature, device_summary(device_id) AS summary FROM readings ORDER BY time
SELECT device_summary_no_close(device_id) AS summary FROM readings WHERE device_id = 'd1'
SELECT device_summary_no_close(device_id) AS summary FROM readings WHERE device_id = 'd2'
SELECT insert_probe(device_id) FROM readings WHERE device_id = 'd1'
SELECT COUNT(*) AS cnt FROM probe_table
SELECT create_table_probe(device_id) FROM readings WHERE device_id = 'd1'
SELECT * FROM should_not_exist_local_probe
SELECT drop_table_probe(device_id) FROM readings WHERE device_id = 'd1'
SELECT device_id FROM device_info ORDER BY device_id
SELECT local_query_udaf_before_start(temperature) AS total FROM readings
SELECT device_id, local_query_grouped_udaf_before_start(temperature) AS total FROM readings GROUP BY device_id, temperature ORDER BY device_id
SELECT device_id, local_query_grouped_udaf_agg_pushdown(temperature) AS total FROM readings GROUP BY device_id ORDER BY device_id
SELECT local_query_udaf_add_input(temperature) AS total FROM readings
SELECT local_query_udaf_combine_state(temperature) AS total FROM readings
SELECT local_query_udaf_output_final(temperature) AS total FROM readings
SELECT local_query_udaf_before_destroy(temperature) AS total FROM readings
SELECT * FROM device_id_list('id:')
SELECT * FROM device_id_list_in_process('id:')
SELECT device_name FROM enrich_device_name_at_before_start((SELECT device_id FROM readings ORDER BY time)) order by device_name
SELECT device_name FROM enrich_device_name_in_process((SELECT device_id FROM readings ORDER BY time)) order by device_name
SELECT device_name(device_id) AS name FROM readings WHERE device_id = 'd1'
SELECT secret_query(device_id) FROM readings WHERE device_id = 'd1'
DROP USER iotdb_local_user
CREATE USER iotdb_local_user 'iotdbLocalPw123456'
DROP USER iotdb_local_user
