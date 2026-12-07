CREATE DATABASE test_from_ieee754_64_big_endian
USE test_from_ieee754_64_big_endian
CREATE TABLE table1(c_blob BLOB, c_int64 INT64, c_text TEXT)
INSERT INTO table1(time, c_blob) VALUES (1, X'3FF4000000000000')
INSERT INTO table1(time, c_blob) VALUES (2, X'C004000000000000')
INSERT INTO table1(time, c_blob) VALUES (3, X'0000000000000000')
INSERT INTO table1(time, c_blob) VALUES (4, X'400921FB54442D18')
INSERT INTO table1(time, c_blob) VALUES (5, X'7FF8000000000000')
INSERT INTO table1(time, c_blob) VALUES (6, X'7FF0000000000000')
INSERT INTO table1(time, c_blob) VALUES (7, null)
INSERT INTO table1(time, c_blob) VALUES (8, X'3FF40000')
INSERT INTO table1(time, c_blob) VALUES (9, X'3FF400000000000000')
INSERT INTO table1(time, c_int64, c_text) VALUES (10, 1000, 'invalid_type')
SELECT time, from_ieee754_64(c_blob) AS "from_ieee754_64(c_blob)" FROM table1 WHERE time <= 7
SELECT from_ieee754_64(c_int64) FROM table1 WHERE time = 10
SELECT from_ieee754_64(c_text) FROM table1 WHERE time = 10
SELECT from_ieee754_64() FROM table1
SELECT from_ieee754_64(c_blob, c_blob) FROM table1 WHERE time = 1
SELECT from_ieee754_64(c_blob) FROM table1 WHERE time = 8
SELECT from_ieee754_64(c_blob) FROM table1 WHERE time = 9
