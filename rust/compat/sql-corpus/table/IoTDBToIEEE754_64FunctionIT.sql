CREATE DATABASE test_to_ieee754_64_big_endian
USE test_to_ieee754_64_big_endian
CREATE TABLE table1(c_double DOUBLE, c_int64 INT64, c_text TEXT)
INSERT INTO table1(time, c_double) VALUES (1, 1.25)
INSERT INTO table1(time, c_double) VALUES (2, -2.5)
INSERT INTO table1(time, c_double) VALUES (3, 0.0)
INSERT INTO table1(time, c_double) VALUES (4, 3.1415926535)
INSERT INTO table1(time, c_double) VALUES (5, null)
INSERT INTO table1(time, c_int64, c_text) VALUES (6, 1000, 'invalid_type')
SELECT time, to_ieee754_64(c_double) AS "to_ieee754_64(c_double)" FROM table1 WHERE time <= 5
SELECT to_ieee754_64(c_int64) FROM table1 WHERE time = 6
SELECT to_ieee754_64(c_text) FROM table1 WHERE time = 6
SELECT to_ieee754_64() FROM table1
SELECT to_ieee754_64(c_double, c_double) FROM table1 WHERE time = 1
