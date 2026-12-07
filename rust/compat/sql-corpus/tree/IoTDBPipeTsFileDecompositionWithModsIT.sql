CREATE DATABASE root.sg1
CREATE DATABASE root.sg1
CREATE ALIGNED TIMESERIES root.sg1.d1(s1 FLOAT, s2 FLOAT, s3 FLOAT)
CREATE TIMESERIES root.sg1.d2.s1 WITH DATATYPE=FLOAT
CREATE TIMESERIES root.sg1.d2.s2 WITH DATATYPE=FLOAT
CREATE ALIGNED TIMESERIES root.sg1.d3(s1 FLOAT, s2 FLOAT, s3 FLOAT)
INSERT INTO root.sg1.d1(time, s1, s2, s3) ALIGNED VALUES (1, 1.0, 2.0, 3.0), (2, 1.1, 2.1, 3.1), (3, 1.2, 2.2, 3.2), (4, 1.3, 2.3, 3.3), (5, 1.4, 2.4, 3.4)
INSERT INTO root.sg1.d2(time, s1, s2) VALUES (1, 10.0, 20.0), (2, 10.1, 20.1), (3, 10.2, 20.2), (4, 10.3, 20.3), (5, 10.4, 20.4)
INSERT INTO root.sg1.d3(time, s1, s2, s3) ALIGNED VALUES (1, 100.0, 200.0, 300.0), (2, 100.1, 200.1, 300.1), (3, 100.2, 200.2, 300.2)
FLUSH
DELETE FROM root.sg1.d1.s1 WHERE time >= 2 AND time <= 4
INSERT INTO root.sg1.d3(time, s1, s2, s3) ALIGNED VALUES (1, 100.0, 200.0, 300.0), (2, 100.1, 200.1, 300.1), (3, 100.2, 200.2, 300.2)
CREATE ALIGNED TIMESERIES root.sg1.d4(s1 FLOAT, s2 FLOAT, s3 FLOAT)
INSERT INTO root.sg1.d4(time, s1, s2, s3) ALIGNED VALUES
FLUSH
DELETE FROM root.sg1.d4.s1 WHERE time <= 10000
DELETE FROM root.sg1.d4.s2 WHERE time > 1000
DELETE FROM root.sg1.d4.s3 WHERE time <= 8000
DELETE FROM root.sg1.d2.*
DELETE FROM root.sg1.d3.*
FLUSH
SELECT * FROM root.sg1.d1 ORDER BY time
SELECT * FROM root.sg1.d1 ORDER BY time
SELECT * FROM root.sg1.d2 ORDER BY time
SELECT * FROM root.sg1.d3 ORDER BY time
SELECT s1 FROM root.sg1.d1 WHERE time >= 2 AND time <= 4
SELECT COUNT(**) FROM root.sg1.d4
CREATE DATABASE root.sg1
CREATE DATABASE root.sg1
CREATE ALIGNED TIMESERIES root.sg1.d1(s1 FLOAT, s2 FLOAT, s3 FLOAT)
CREATE TIMESERIES root.sg1.d2.s1 WITH DATATYPE=FLOAT
CREATE TIMESERIES root.sg1.d2.s2 WITH DATATYPE=FLOAT
CREATE ALIGNED TIMESERIES root.sg1.d3(s1 FLOAT, s2 FLOAT, s3 FLOAT)
INSERT INTO root.sg1.d1(time, s1, s2, s3) ALIGNED VALUES (1, 1.0, 2.0, 3.0), (2, 1.1, 2.1, 3.1), (3, 1.2, 2.2, 3.2), (4, 1.3, 2.3, 3.3), (5, 1.4, 2.4, 3.4)
INSERT INTO root.sg1.d2(time, s1, s2) VALUES (1, 10.0, 20.0), (2, 10.1, 20.1), (3, 10.2, 20.2), (4, 10.3, 20.3), (5, 10.4, 20.4)
INSERT INTO root.sg1.d3(time, s1, s2, s3) ALIGNED VALUES (1, 100.0, 200.0, 300.0), (2, 100.1, 200.1, 300.1), (3, 100.2, 200.2, 300.2)
FLUSH
DELETE FROM root.sg1.d1.s1 WHERE time >= 2 AND time <= 4
INSERT INTO root.sg1.d3(time, s1, s2, s3) ALIGNED VALUES (1, 100.0, 200.0, 300.0), (2, 100.1, 200.1, 300.1), (3, 100.2, 200.2, 300.2)
CREATE ALIGNED TIMESERIES root.sg1.d4(s1 FLOAT, s2 FLOAT, s3 FLOAT)
INSERT INTO root.sg1.d4(time, s1, s2, s3) ALIGNED VALUES
FLUSH
DELETE FROM root.sg1.d4.s1 WHERE time <= 10000
DELETE FROM root.sg1.d4.s2 WHERE time > 1000
DELETE FROM root.sg1.d4.s3 WHERE time <= 8000
DELETE FROM root.sg1.d2.*
DELETE FROM root.sg1.d3.*
FLUSH
SELECT * FROM root.sg1.d1 ORDER BY time
SELECT * FROM root.sg1.d1 ORDER BY time
SELECT * FROM root.sg1.d2 ORDER BY time
SELECT * FROM root.sg1.d3 ORDER BY time
SELECT s1 FROM root.sg1.d1 WHERE time >= 2 AND time <= 4
SELECT COUNT(**) FROM root.sg1.d4
CREATE DATABASE root.sg1
CREATE DATABASE root.sg1
INSERT INTO root.sg1.d1(time, s1) ALIGNED VALUES
INSERT INTO root.sg1.d1(time, s2) ALIGNED VALUES
INSERT INTO root.sg1.d1(time, s3) ALIGNED VALUES
INSERT INTO root.sg1.d1(time, s4) ALIGNED VALUES
INSERT INTO root.sg1.d1(time, s5) ALIGNED VALUES
FLUSH
FLUSH
SELECT COUNT(**) FROM root.sg1.d1
SELECT COUNT(**) FROM root.sg1.d1
SELECT COUNT(s1) FROM root.sg1.d1
SELECT COUNT(s2) FROM root.sg1.d1
SELECT COUNT(s3) FROM root.sg1.d1
SELECT COUNT(s4) FROM root.sg1.d1
SELECT COUNT(s5) FROM root.sg1.d1
SELECT COUNT(s1) FROM root.sg1.d1 WHERE time >= 10 AND time <= 4000 AND time % 10 = 0
SELECT COUNT(s2) FROM root.sg1.d1 WHERE time >= 10010 AND time <= 14000 AND time % 10 = 0
SELECT COUNT(s3) FROM root.sg1.d1 WHERE time >= 20010 AND time <= 24000 AND time % 10 = 0
SELECT COUNT(s4) FROM root.sg1.d1 WHERE time >= 30010 AND time <= 34000 AND time % 10 = 0
SELECT COUNT(s5) FROM root.sg1.d1 WHERE time >= 40010 AND time <= 44000 AND time % 10 = 0
SELECT COUNT(s1) FROM root.sg1.d1 WHERE time >= 1 AND time < 10
SELECT COUNT(s2) FROM root.sg1.d1 WHERE time >= 10001 AND time < 10010
SELECT COUNT(s3) FROM root.sg1.d1 WHERE time >= 20001 AND time < 20010
SELECT COUNT(s4) FROM root.sg1.d1 WHERE time >= 30001 AND time < 30010
SELECT COUNT(s5) FROM root.sg1.d1 WHERE time >= 40001 AND time < 40010
SELECT COUNT(s1) FROM root.sg1.d1 WHERE time > 4000 AND time <= 20000
SELECT COUNT(s2) FROM root.sg1.d1 WHERE time > 14000 AND time <= 30000
SELECT COUNT(s3) FROM root.sg1.d1 WHERE time > 24000 AND time <= 40000
SELECT COUNT(s4) FROM root.sg1.d1 WHERE time > 34000 AND time <= 50000
SELECT COUNT(s5) FROM root.sg1.d1 WHERE time > 44000 AND time <= 60000
SELECT COUNT(s1) FROM root.sg1.d1 WHERE time >= 10 AND time <= 4000 AND time % 10 != 0
SELECT COUNT(s2) FROM root.sg1.d1 WHERE time >= 10010 AND time <= 14000 AND time % 10 != 0
SELECT COUNT(s3) FROM root.sg1.d1 WHERE time >= 20010 AND time <= 24000 AND time % 10 != 0
SELECT COUNT(s4) FROM root.sg1.d1 WHERE time >= 30010 AND time <= 34000 AND time % 10 != 0
SELECT COUNT(s5) FROM root.sg1.d1 WHERE time >= 40010 AND time <= 44000 AND time % 10 != 0
CREATE DATABASE root.sg1
CREATE DATABASE root.sg1
INSERT INTO root.sg1.d1(time, s1) VALUES
INSERT INTO root.sg1.d1(time, s2) VALUES
INSERT INTO root.sg1.d1(time, s3) VALUES
INSERT INTO root.sg1.d1(time, s4) VALUES
INSERT INTO root.sg1.d1(time, s5) VALUES
FLUSH
FLUSH
SELECT COUNT(**) FROM root.sg1.d1
SELECT COUNT(**) FROM root.sg1.d1
SELECT COUNT(s1) FROM root.sg1.d1
SELECT COUNT(s2) FROM root.sg1.d1
SELECT COUNT(s3) FROM root.sg1.d1
SELECT COUNT(s4) FROM root.sg1.d1
SELECT COUNT(s5) FROM root.sg1.d1
SELECT COUNT(s1) FROM root.sg1.d1 WHERE time >= 10 AND time <= 4000 AND time % 10 = 0
SELECT COUNT(s2) FROM root.sg1.d1 WHERE time >= 10010 AND time <= 14000 AND time % 10 = 0
SELECT COUNT(s3) FROM root.sg1.d1 WHERE time >= 20010 AND time <= 24000 AND time % 10 = 0
SELECT COUNT(s4) FROM root.sg1.d1 WHERE time >= 30010 AND time <= 34000 AND time % 10 = 0
SELECT COUNT(s5) FROM root.sg1.d1 WHERE time >= 40010 AND time <= 44000 AND time % 10 = 0
SELECT COUNT(s1) FROM root.sg1.d1 WHERE time >= 1 AND time < 10
SELECT COUNT(s2) FROM root.sg1.d1 WHERE time >= 10001 AND time < 10010
SELECT COUNT(s3) FROM root.sg1.d1 WHERE time >= 20001 AND time < 20010
SELECT COUNT(s4) FROM root.sg1.d1 WHERE time >= 30001 AND time < 30010
SELECT COUNT(s5) FROM root.sg1.d1 WHERE time >= 40001 AND time < 40010
SELECT COUNT(s1) FROM root.sg1.d1 WHERE time > 4000 AND time <= 20000
SELECT COUNT(s2) FROM root.sg1.d1 WHERE time > 14000 AND time <= 30000
SELECT COUNT(s3) FROM root.sg1.d1 WHERE time > 24000 AND time <= 40000
SELECT COUNT(s4) FROM root.sg1.d1 WHERE time > 34000 AND time <= 50000
SELECT COUNT(s5) FROM root.sg1.d1 WHERE time > 44000 AND time <= 60000
SELECT COUNT(s1) FROM root.sg1.d1 WHERE time >= 10 AND time <= 4000 AND time % 10 != 0
SELECT COUNT(s2) FROM root.sg1.d1 WHERE time >= 10010 AND time <= 14000 AND time % 10 != 0
SELECT COUNT(s3) FROM root.sg1.d1 WHERE time >= 20010 AND time <= 24000 AND time % 10 != 0
SELECT COUNT(s4) FROM root.sg1.d1 WHERE time >= 30010 AND time <= 34000 AND time % 10 != 0
SELECT COUNT(s5) FROM root.sg1.d1 WHERE time >= 40010 AND time <= 44000 AND time % 10 != 0
