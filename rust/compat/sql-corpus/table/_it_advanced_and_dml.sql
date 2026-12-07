CREATE DATABASE itdb
USE itdb
CREATE TABLE t1 (region TAG, dev TAG, model ATTRIBUTE, v1 DOUBLE FIELD, v2 INT32 FIELD)
CREATE TABLE t2 (dev TAG, label STRING FIELD)
INSERT INTO t1(time, region, dev, model, v1, v2) VALUES (1000, 'us', 'd1', 'M1', 10.0, 100), (2000, 'us', 'd1', 'M1', 20.0, 200), (3000, 'us', 'd1', 'M1', 30.0, 300), (1000, 'eu', 'd2', 'M1', 5.0, 50)
INSERT INTO t2(time, dev, label) VALUES (1000, 'd1', 'primary'), (1000, 'd2', 'backup')
SELECT t1.time, t1.dev, t1.v1, t2.label FROM t1 INNER JOIN t2 ON t1.dev = t2.dev AND t1.time = t2.time ORDER BY t1.dev ASC
SELECT t1.time, t1.dev, t2.label FROM t1 LEFT JOIN t2 ON t1.dev = t2.dev AND t1.time = t2.time ORDER BY t1.time ASC, t1.dev ASC
WITH d1_rows AS (SELECT time, v2 FROM t1 WHERE dev IN (SELECT dev FROM t2 WHERE label = 'primary')) SELECT count(v2) AS c, sum(v2) AS s FROM d1_rows
SELECT time, ROW_NUMBER() OVER (PARTITION BY dev ORDER BY time ASC) AS rn FROM t1 WHERE dev = 'd1' ORDER BY time ASC
UPDATE t1 SET model = 'M2' WHERE region = 'us'
SHOW DEVICES FROM t1
FLUSH
DELETE FROM t1 WHERE region = 'us' AND time >= 1000 AND time <= 2000
SELECT time, region, dev, model, v1 FROM t1 ORDER BY time ASC, dev ASC
DROP DATABASE itdb
