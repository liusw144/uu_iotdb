CREATE DATABASE test_to_big_endian_32
USE test_to_big_endian_32
CREATE TABLE table1(c_int32 INT32, c_text TEXT, c_boolean BOOLEAN)
INSERT INTO table1(time, c_int32) VALUES (1, 16909060)
INSERT INTO table1(time, c_int32) VALUES (2, -1)
INSERT INTO table1(time, c_int32) VALUES (3, 0)
INSERT INTO table1(time, c_int32) VALUES (4, 2147483647)
INSERT INTO table1(time, c_int32) VALUES (5, -2147483648)
INSERT INTO table1(time, c_int32, c_text, c_boolean) VALUES (6, null, 'text_value', true)
SELECT time, to_big_endian_32(c_int32) as "to_big_endian_32(c_int32)" FROM table1
SELECT to_big_endian_32(c_text) FROM table1
SELECT to_big_endian_32(c_boolean) FROM table1
SELECT to_big_endian_32() FROM table1
SELECT to_big_endian_32(c_int32, c_int32) FROM table1
