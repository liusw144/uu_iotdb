CREATE DATABASE test_from_ieee754_32_big_endian
USE test_from_ieee754_32_big_endian
CREATE TABLE table1(c_blob BLOB, c_int32 INT32, c_text TEXT)
INSERT INTO table1(time, c_blob) VALUES (1, X'3FA00000')
INSERT INTO table1(time, c_blob) VALUES (2, X'C0200000')
INSERT INTO table1(time, c_blob) VALUES (3, X'00000000')
INSERT INTO table1(time, c_blob) VALUES (4, X'40490E56')
INSERT INTO table1(time, c_blob) VALUES (5, X'7FC00000')
INSERT INTO table1(time, c_blob) VALUES (6, X'7F800000')
INSERT INTO table1(time, c_blob) VALUES (7, null)
INSERT INTO table1(time, c_blob) VALUES (8, X'3F40')
INSERT INTO table1(time, c_blob) VALUES (9, X'3F40000000')
INSERT INTO table1(time, c_int32, c_text) VALUES (10, 100, 'invalid_type')
SELECT time, from_ieee754_32(c_blob) AS "from_ieee754_32(c_blob)" FROM table1 WHERE time <= 7
SELECT from_ieee754_32(c_int32) FROM table1 WHERE time = 10
SELECT from_ieee754_32(c_text) FROM table1 WHERE time = 10
SELECT from_ieee754_32() FROM table1
SELECT from_ieee754_32(c_blob, c_blob) FROM table1 WHERE time = 1
SELECT from_ieee754_32(c_blob) FROM table1 WHERE time = 8
SELECT from_ieee754_32(c_blob) FROM table1 WHERE time = 9
