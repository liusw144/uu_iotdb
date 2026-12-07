CREATE DATABASE test_to_little_endian_64
USE test_to_little_endian_64
CREATE TABLE table1(c_int64 INT64, c_int32 INT32, c_text TEXT)
INSERT INTO table1(time, c_int64) VALUES (1, 72623859790382856)
INSERT INTO table1(time, c_int64) VALUES (2, -1)
INSERT INTO table1(time, c_int64) VALUES (3, 0)
INSERT INTO table1(time, c_int64) VALUES (4, 9223372036854775807)
INSERT INTO table1(time, c_int64) VALUES (5, -9223372036854775808)
INSERT INTO table1(time, c_int64, c_int32, c_text) VALUES (6, null, 123, 'some_text')
SELECT time, to_little_endian_64(c_int64) as "to_little_endian_64(c_int64)" FROM table1
SELECT to_little_endian_64(c_int32) FROM table1
SELECT to_little_endian_64(c_text) FROM table1
SELECT to_little_endian_64() FROM table1
SELECT to_little_endian_64(c_int64, c_int64) FROM table1
