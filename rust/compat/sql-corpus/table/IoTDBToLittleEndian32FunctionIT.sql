CREATE DATABASE test_to_little_endian_32
USE test_to_little_endian_32
CREATE TABLE table1(c_int32 INT32, c_int64 INT64, c_text TEXT)
INSERT INTO table1(time, c_int32) VALUES (1, 16909060)
INSERT INTO table1(time, c_int32) VALUES (2, -1)
INSERT INTO table1(time, c_int32) VALUES (3, 0)
INSERT INTO table1(time, c_int32) VALUES (4, 2147483647)
INSERT INTO table1(time, c_int32) VALUES (5, -2147483648)
INSERT INTO table1(time, c_int32, c_int64, c_text) VALUES (6, null, 123, 'some_text')
SELECT time, to_little_endian_32(c_int32) as "to_little_endian_32(c_int32)" FROM table1
SELECT to_little_endian_32(c_int64) FROM table1
SELECT to_little_endian_32(c_text) FROM table1
SELECT to_little_endian_32() FROM table1
SELECT to_little_endian_32(c_int32, c_int32) FROM table1
