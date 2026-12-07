CREATE DATABASE test
USE test
CREATE TABLE beidou(device_id STRING TAG, department STRING FIELD, altitude DOUBLE FIELD)
INSERT INTO beidou VALUES (2025-01-01T00:00:00, 'd1', 'DEP1', 480.5)
INSERT INTO beidou VALUES (2025-01-01T00:01:00, 'd1', 'DEP1', 510.2)
INSERT INTO beidou VALUES (2025-01-01T00:02:00, 'd1', 'DEP1', 508.7)
INSERT INTO beidou VALUES (2025-01-01T00:04:00, 'd1', 'DEP1', 495.0)
INSERT INTO beidou VALUES (2025-01-01T00:05:00, 'd1', 'DEP1', 523.0)
INSERT INTO beidou VALUES (2025-01-01T00:06:00, 'd1', 'DEP1', 517.4)
INSERT INTO beidou VALUES (2025-01-01T00:07:00, 'd2', 'DEP1', 530.1)
INSERT INTO beidou VALUES (2025-01-01T00:08:00, 'd2', 'DEP1', 540.4)
INSERT INTO beidou VALUES (2025-01-01T00:09:00, 'd2', 'DEP1', 498.2)
INSERT INTO beidou VALUES (2025-01-01T00:10:00, 'd3', 'DEP2', 470.0)
INSERT INTO beidou VALUES (2025-01-01T00:11:00, 'd3', 'DEP2', 505.0)
INSERT INTO beidou VALUES (2025-01-01T00:12:00, 'd3', 'DEP2', 480.0)
INSERT INTO beidou VALUES (2025-01-01T00:13:00, 'd4', 'DEP_1', 450)
INSERT INTO beidou VALUES (2025-01-01T00:14:00, 'd4', 'DEP_1', 470)
INSERT INTO beidou VALUES (2025-01-01T00:15:00, 'd4', 'DEP_1', 490)
INSERT INTO beidou VALUES (2024-01-01T00:30:00, 'd1', 'DEP_1', 600)
INSERT INTO beidou VALUES (2025-01-01T02:00:00, 'd1', 'DEP_1', 570)
CREATE TABLE t1(totalprice DOUBLE FIELD)
INSERT INTO t1 VALUES (2025-01-01T00:01:00, 10)
INSERT INTO t1 VALUES (2025-01-01T00:02:00, 20)
INSERT INTO t1 VALUES (2025-01-01T00:03:00, 30)
INSERT INTO t1 VALUES (2025-01-01T00:04:00, 40)
INSERT INTO t1 VALUES (2025-01-01T00:05:00, 10)
INSERT INTO t1 VALUES (2025-01-01T00:06:00, 20)
INSERT INTO t1 VALUES (2025-01-01T00:07:00, 30)
CREATE TABLE t2(totalprice DOUBLE FIELD)
INSERT INTO t2 VALUES (2025-01-01T00:01:00, 4)
INSERT INTO t2 VALUES (2025-01-01T00:02:00, 6)
INSERT INTO t2 VALUES (2025-01-01T00:03:00, 5)
INSERT INTO t2 VALUES (2025-01-01T00:04:00, 13)
CREATE TABLE t3(totalprice DOUBLE FIELD)
INSERT INTO t3 VALUES (2025-01-01T00:01:00, 4)
INSERT INTO t3 VALUES (2025-01-01T00:02:00, 6)
INSERT INTO t3 VALUES (2025-01-01T00:03:00, 7)
INSERT INTO t3 VALUES (2025-01-01T00:04:00, 7)
INSERT INTO t3 VALUES (2025-01-01T00:05:00, -8)
create table orders (customer_id TAG, region ATTRIBUTE, order_date DATE, product TEXT, status BOOLEAN, number INT64, totalprice DOUBLE, quantity INT32, discount FLOAT, receipt BLOB)
insert into orders values(1748736000000, '100', 'beijing', '2025-06-01', 'table', true, 100, 55000.5, 5, 0.95, X'526563656970743130305F3230323530363031')
insert into orders values(1748736600000, '100', 'beijing', '2025-06-01', 'table', true, 255, 13200.3, 10, 0.90, X'526563656970743130305F3230323530363031')
insert into orders values(1748737200000, '100', 'beijing', '2025-06-01', 'table', true, 888, 12400, 20, 0.85, X'526563656970743130305F3230323530363031')
insert into orders values(1748737800000, '100', 'beijing', '2025-06-01', 'table', true, 55, 9998.3, 2, 1.00, X'526563656970743130305F3230323530363031')
insert into orders values(1748739600000, '100', 'beijing', '2025-06-01', 'table', true, 666, 9998.3, 15, 0.92, X'526563656970743130305F3230323530363031')
insert into orders values(1748822400000, '101', 'shanghai', '2025-06-02', 'door', false, 608, 12350.5, 8, 0.88, X'526563656970743130315F3230323530363032')
insert into orders values(1748826000000, '101', 'shanghai', '2025-06-02', 'door', true, 1000, 667849.9, 12, 0.80, X'526563656970743130315F3230323530363032')
insert into orders values(1748831400000, '101', 'shanghai', '2025-06-02', 'door', true, 360, 33920.5, 6, 0.85, X'526563656970743130315F3230323530363032')
insert into orders values(1748835000000, '101', 'shanghai', '2025-06-02', 'door', true, 150, 33920.5, 3, 1.00, X'526563656970743130315F3230323530363032')
insert into orders values(1748923200000, '100', 'beijing', '2025-06-03', 'table', true, 150, 11230.4, 4, 0.97, X'526563656970743130305F3230323530363033')
insert into orders values(1748923300000, '101', 'beijing', '2025-06-04', 'table', true, 50, 55000.00, 2, 0.90, X'526563656970743130315F3230323530363034')
insert into orders values(1748924300000, '102', 'beijing', '2025-06-05', 'table', true, 50, 65000.00, 1, 0.85, X'526563656970743130325F3230323530363035')
SELECT * FROM ( SELECT time, device_id, altitude FROM beidou WHERE department = 'DEP1' AND time >= 2025-01-01T00:00:00 AND time < 2025-01-01T01:00:00 )MATCH_RECOGNIZE ( PARTITION BY device_id ORDER BY time MEASURES MATCH_NUMBER() AS match, RPR_FIRST(A.time) AS event_start, RPR_LAST(A.time) AS event_end, MAX(A.altitude) AS max_altitude, SUM(A.altitude) AS sum_altitude, COUNT(A.altitude) AS count ONE ROW PER MATCH PATTERN (A+) DEFINE A AS A.altitude > 500 ) AS m ORDER BY device_id, match
SELECT m.time, m.match, m.count1, m.count2, m.max, m.min, m.sum1, m.sum2, m.avg1, m.avg2, m.totalprice FROM t1 MATCH_RECOGNIZE ( ORDER BY time MEASURES MATCH_NUMBER() AS match, COUNT(totalprice) AS count1, FINAL COUNT(totalprice) AS count2, MAX(totalprice) AS max, MIN(totalprice) AS min, SUM(totalprice) AS sum1, FINAL SUM(totalprice) AS sum2, AVG(totalprice) AS avg1, FINAL AVG(totalprice) AS avg2 ALL ROWS PER MATCH PATTERN (A B C D?) DEFINE A AS A.totalprice = 10, B AS B.totalprice = 20, C AS C.totalprice = 30, D AS D.totalprice = 40 ) AS m
SELECT m.time, m.match, m.label, m.count_0, m.count_1, m.count_2, m.count_c, m.final_count_c, m.count_u, m.final_count_u, m.totalprice FROM t1 MATCH_RECOGNIZE ( ORDER BY time MEASURES MATCH_NUMBER() AS match, CLASSIFIER() AS label, COUNT() AS count_0, COUNT(*) AS count_1, COUNT(totalprice) AS count_2, COUNT(C.totalprice) AS count_c, FINAL COUNT(C.totalprice) AS final_count_c, COUNT(U.totalprice) AS count_u, FINAL COUNT(U.totalprice) AS final_count_u ALL ROWS PER MATCH PATTERN (A B C D?) SUBSET U = (B, D) DEFINE A AS A.totalprice = 10, B AS B.totalprice = 20, C AS C.totalprice = 30, D AS D.totalprice = 40 ) AS m
SELECT m.time, m.match, m.label, m.sum, m.sum_c, m.final_sum_c, m.sum_u, m.final_sum_u, m.totalprice FROM t1 MATCH_RECOGNIZE ( ORDER BY time MEASURES MATCH_NUMBER() AS match, CLASSIFIER() AS label, SUM(totalprice) AS sum, SUM(C.totalprice) AS sum_c, FINAL SUM(C.totalprice) AS final_sum_c, SUM(U.totalprice) AS sum_u, FINAL SUM(U.totalprice) AS final_sum_u ALL ROWS PER MATCH PATTERN (A B C D?) SUBSET U = (B, D) DEFINE A AS A.totalprice = 10, B AS B.totalprice = 20, C AS C.totalprice = 30, D AS D.totalprice = 40 ) AS m
SELECT m.time, m.match, m.label, m.avg, m.avg_c, m.final_avg_c, m.avg_u, m.final_avg_u, m.totalprice FROM t1 MATCH_RECOGNIZE ( ORDER BY time MEASURES MATCH_NUMBER() AS match, CLASSIFIER() AS label, AVG(totalprice) AS avg, AVG(C.totalprice) AS avg_c, FINAL AVG(C.totalprice) AS final_avg_c, AVG(U.totalprice) AS avg_u, FINAL AVG(U.totalprice) AS final_avg_u ALL ROWS PER MATCH PATTERN (A B C D?) SUBSET U = (B, D) DEFINE A AS A.totalprice = 10, B AS B.totalprice = 20, C AS C.totalprice = 30, D AS D.totalprice = 40 ) AS m
SELECT m.time, m.match, m.firstTime, m.lastTime, m.maxTime, m.minTime, m.firstVal, m.lastVal FROM t1 MATCH_RECOGNIZE ( ORDER BY time MEASURES MATCH_NUMBER() AS match, FIRST_BY(time, totalprice) AS firstTime, LAST_BY(time, totalprice) AS lastTime, MAX_BY(time, totalprice) AS maxTime, MIN_BY(time, totalprice) AS minTime, FIRST(totalprice) AS firstVal, LAST(totalprice) AS lastVal ALL ROWS PER MATCH PATTERN (A B C D?) DEFINE A AS totalprice = 10, B AS totalprice = 20, C AS totalprice = 30, D AS totalprice = 40 ) AS m
SELECT m.time, m.match, m.mode, m.extreme, ROUND(m.avg, 6) AS avg, ROUND(m.var_0, 6) AS var_0, ROUND(m.var_1, 6) AS var_1, ROUND(m.var_2, 6) AS var_2, ROUND(m.std_0, 6) AS std_0, ROUND(m.std_1, 6) AS std_1, ROUND(m.std_2, 6) AS std_2 FROM t3 MATCH_RECOGNIZE ( ORDER BY time MEASURES MATCH_NUMBER() AS match, MODE(totalprice) AS mode, EXTREME(totalprice) AS extreme, AVG(totalprice) AS avg, VARIANCE(totalprice) AS var_0, VAR_SAMP(totalprice) AS var_1, VAR_POP(totalprice) AS var_2, STDDEV(totalprice) AS std_0, STDDEV_SAMP(totalprice) AS std_1, STDDEV_POP(totalprice) AS std_2 ALL ROWS PER MATCH PATTERN (A+) DEFINE A AS true ) AS m
SELECT m.time, m.match, m.label, m.avg, m.running_avg_b, m.totalprice FROM t2 MATCH_RECOGNIZE ( ORDER BY time MEASURES MATCH_NUMBER() AS match, CLASSIFIER() AS label, RUNNING AVG(totalprice) AS avg, RUNNING AVG(B.totalprice) AS running_avg_b ALL ROWS PER MATCH PATTERN ((A | B)*) DEFINE A AS AVG(totalprice) = 5 ) AS m
SELECT m.match, m.count_total FROM orders MATCH_RECOGNIZE ( ORDER BY time MEASURES MATCH_NUMBER() AS match, COUNT(totalprice) AS count_total, L.time AS time ONE ROW PER MATCH PATTERN (A B C D E F G H I J K L) DEFINE A AS A.customer_id = '100', B AS B.region = 'beijing', C AS C.order_date = CAST('2025-06-01' AS DATE), D AS D.product = 'table', E AS E.status = true, F AS F.number = 608, G AS G.totalprice = 667849.9, H AS H.quantity = 6, I AS I.discount = 1.00, J AS J.receipt = X'526563656970743130305F3230323530363033', K AS K.time = 1748923300000, L AS L.time = CAST('2025-06-03 04:18:20' AS TIMESTAMP) ) AS m
SELECT m.match, m.cnt FROM orders MATCH_RECOGNIZE ( ORDER BY time MEASURES MATCH_NUMBER() AS match, COUNT(*) AS cnt ONE ROW PER MATCH PATTERN (A) DEFINE A AS A.order_date = CAST('2025-06-01' AS DATE) AND A.time = CAST('2025-06-01 00:00:00' AS TIMESTAMP) AND A.number = CAST('100' AS INT64) AND A.quantity = CAST('5' AS INT32) AND A.quantity = CAST('5' AS INT64) AND A.discount = 0.95 AND A.discount = CAST('0.95' AS FLOAT) AND A.discount = CAST('0.95' AS DOUBLE) AND A.totalprice = CAST('55000.5' AS DOUBLE) AND A.status = CAST('true' AS BOOLEAN) AND A.receipt = CAST(X'526563656970743130305F3230323530363031' AS BLOB) AND CAST(A.quantity AS INT64) = CAST('5' AS INT64) AND CAST(A.quantity AS INT64) = CAST(5 AS INT64) ) AS m
