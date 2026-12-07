CREATE DATABASE test_to_ieee754_32_big_endian
USE test_to_ieee754_32_big_endian
CREATE TABLE table1(c_float FLOAT, c_int32 INT32, c_text TEXT)
INSERT INTO table1(time, c_float) VALUES (1, 1.25)
INSERT INTO table1(time, c_float) VALUES (2, -2.5)
INSERT INTO table1(time, c_float) VALUES (3, 0.0)
INSERT INTO table1(time, c_float) VALUES (4, 3.1415)
INSERT INTO table1(time, c_float) VALUES (5, null)
INSERT INTO table1(time, c_int32, c_text) VALUES (6, 100, 'invalid_type')
SELECT time, to_ieee754_32(c_float) AS "to_ieee754_32(c_float)" FROM table1 WHERE time <= 5
SELECT to_ieee754_32(c_int32) FROM table1 WHERE time = 6
SELECT to_ieee754_32(c_text) FROM table1 WHERE time = 6
SELECT to_ieee754_32() FROM table1
SELECT to_ieee754_32(c_float, c_float) FROM table1 WHERE time = 1
