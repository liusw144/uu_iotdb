CREATE DATABASE test_spooky_hash_v2_32_function
USE test_spooky_hash_v2_32_function
CREATE TABLE table1(c_text TEXT FIELD, c_string STRING FIELD, c_blob BLOB FIELD, c_int INT32 FIELD)
INSERT INTO table1(time, c_text, c_string) VALUES (1, 'hello', 'hello')
INSERT INTO table1(time, c_text, c_string) VALUES (2, '你好', '你好')
INSERT INTO table1(time, c_text, c_string) VALUES (3, '', '')
INSERT INTO table1(time, c_int) VALUES (4, 404)
INSERT INTO table1(time, c_text, c_string) VALUES (5, 'Hello, World!', 'Hello, World!')
INSERT INTO table1(time, c_blob) VALUES (6, x'74657374')
INSERT INTO table1(time, c_text) VALUES (7, '123456789')
SELECT time, spooky_hash_v2_32(c_text) as "spooky_hash_v2_32(c_text)", spooky_hash_v2_32(c_string) as "spooky_hash_v2_32(c_string)" FROM table1 where time < 6
SELECT time, spooky_hash_v2_32(c_blob) as "spooky_hash_v2_32(c_blob)" FROM table1 where time = 6
SELECT time, spooky_hash_v2_32(c_text) as "spooky_hash_v2_32(c_text)" FROM table1 where time = 7
SELECT spooky_hash_v2_32(c_int) FROM table1
SELECT spooky_hash_v2_32(c_text, 'another_arg') FROM table1
SELECT spooky_hash_v2_32() FROM table1
