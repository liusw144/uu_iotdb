CREATE DATABASE test
USE test
CREATE TABLE table1(device_id STRING TAG, s1 DOUBLE FIELD, x INT32 FIELD, y INT32 FIELD)
INSERT INTO table1(time, device_id, s1, x, y) VALUES (1, 'd1', 20.0, 1, 10)
INSERT INTO table1(time, device_id, s1, x, y) VALUES (2, 'd1', 30.0, 2, 20)
INSERT INTO table1(time, device_id, s1, x, y) VALUES (3, 'd2', 20.0, 1, 30)
INSERT INTO table1(time, device_id, s1, x, y) VALUES (4, 'd2', 40.0, 3, 40)
FLUSH
SELECT device_id, avg(s1) FROM table1 GROUP BY ALL ORDER BY device_id
SELECT device_id AS d, avg(s1) AS avg_s1 FROM table1 GROUP BY ALL ORDER BY d
SELECT s1 > 25, count(*) FROM table1 GROUP BY ALL ORDER BY 1
SELECT 'factory_01', count(*) FROM table1 GROUP BY ALL
SELECT 100, count(*) FROM table1 GROUP BY ALL
SELECT device_id, 1, avg(s1) FROM table1 GROUP BY ALL ORDER BY device_id
SELECT sum(x), abs(sum(x)) FROM table1 GROUP BY ALL
SELECT avg(s1) FROM table1 GROUP BY ALL
SELECT s1 + avg(y) FROM table1 GROUP BY ALL
SELECT s1, s1 + avg(y) FROM table1 GROUP BY ALL ORDER BY s1
SELECT *, count(*) FROM table1 GROUP BY ALL ORDER BY time
SELECT device_id, count(*) OVER (PARTITION BY device_id), avg(s1) FROM table1 GROUP BY ALL ORDER BY device_id
SELECT device_id, s1 FROM table1 GROUP BY ALL ORDER BY rank() OVER (ORDER BY s1), device_id
SELECT device_id, rank() OVER (ORDER BY s1), avg(s1) FROM table1 GROUP BY ALL
SELECT device_id, count(*) OVER (PARTITION BY s1), avg(s1) FROM table1 GROUP BY ALL
SELECT device_id, avg(s1) FROM table1 GROUP BY ALL ORDER BY rank() OVER (ORDER BY s1)
SELECT sum(count(*) OVER (PARTITION BY device_id)) FROM table1 GROUP BY ALL
SELECT device_id, count(*) OVER (PARTITION BY device_id ORDER BY device_id ROWS BETWEEN x PRECEDING AND CURRENT ROW), avg(s1) FROM table1 GROUP BY ALL
SELECT device_id, count(*) OVER (PARTITION BY device_id ORDER BY device_id ROWS BETWEEN CURRENT ROW AND x FOLLOWING), avg(s1) FROM table1 GROUP BY ALL
SELECT device_id, count(*) FROM table1 GROUP BY ALL, device_id
SELECT device_id, count(*) FROM table1 GROUP BY ALL, ROLLUP(device_id)
SELECT device_id, count(*) FROM table1 GROUP BY CUBE(device_id), ALL
