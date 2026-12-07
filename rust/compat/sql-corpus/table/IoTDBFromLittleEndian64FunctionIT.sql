CREATE DATABASE test_from_little_endian_64
USE test_from_little_endian_64
CREATE TABLE table1(c_blob BLOB, c_int64 INT64, c_text TEXT)
INSERT INTO table1(time, c_blob) VALUES (1, X'0807060504030201')
INSERT INTO table1(time, c_blob) VALUES (2, X'FFFFFFFFFFFFFFFF')
INSERT INTO table1(time, c_blob) VALUES (3, X'0000000000000000')
INSERT INTO table1(time, c_blob) VALUES (4, X'FFFFFFFFFFFFFF7F')
INSERT INTO table1(time, c_blob) VALUES (5, X'0000000000000080')
INSERT INTO table1(time, c_blob) VALUES (6, null)
INSERT INTO table1(time, c_blob) VALUES (7, X'01020304050607')
INSERT INTO table1(time, c_blob) VALUES (8, X'010203040506070809')
INSERT INTO table1(time, c_int64, c_text) VALUES (9, 100, 'some_text')
SELECT time, from_little_endian_64(c_blob) as "from_little_endian_64(c_blob)" FROM table1 WHERE time <= 6
SELECT from_little_endian_64(c_int64) FROM table1
SELECT from_little_endian_64(c_text) FROM table1
SELECT from_little_endian_64() FROM table1
SELECT from_little_endian_64(c_blob, c_blob) FROM table1
SELECT from_little_endian_64(c_blob) FROM table1 WHERE time = 7
SELECT from_little_endian_64(c_blob) FROM table1 WHERE time = 8
