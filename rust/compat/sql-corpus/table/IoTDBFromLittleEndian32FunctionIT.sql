CREATE DATABASE test_from_little_endian_32
USE test_from_little_endian_32
CREATE TABLE table1(c_blob BLOB, c_int32 INT32, c_text TEXT)
INSERT INTO table1(time, c_blob) VALUES (1, X'04030201')
INSERT INTO table1(time, c_blob) VALUES (2, X'FFFFFFFF')
INSERT INTO table1(time, c_blob) VALUES (3, X'00000000')
INSERT INTO table1(time, c_blob) VALUES (4, X'FFFFFF7F')
INSERT INTO table1(time, c_blob) VALUES (5, X'00000080')
INSERT INTO table1(time, c_blob) VALUES (6, null)
INSERT INTO table1(time, c_blob) VALUES (7, X'010203')
INSERT INTO table1(time, c_blob) VALUES (8, X'0102030405')
INSERT INTO table1(time, c_int32, c_text) VALUES (9, 100, 'some_text')
SELECT time, from_little_endian_32(c_blob) as "from_little_endian_32(c_blob)" FROM table1 WHERE time <= 6
SELECT from_little_endian_32(c_int32) FROM table1
SELECT from_little_endian_32(c_text) FROM table1
SELECT from_little_endian_32() FROM table1
SELECT from_little_endian_32(c_blob, c_blob) FROM table1
SELECT from_little_endian_32(c_blob) FROM table1 WHERE time = 7
SELECT from_little_endian_32(c_blob) FROM table1 WHERE time = 8
