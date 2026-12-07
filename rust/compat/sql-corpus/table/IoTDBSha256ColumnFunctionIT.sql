CREATE DATABASE test_sha256_function
USE test_sha256_function
CREATE TABLE table1(c_text TEXT FIELD, c_string STRING FIELD, c_blob BLOB FIELD, c_int INT32 FIELD)
INSERT INTO table1(time, c_text, c_string) VALUES (1, 'hello', 'hello')
INSERT INTO table1(time, c_text, c_string) VALUES (2, '你好', '你好')
INSERT INTO table1(time, c_text, c_string) VALUES (3, '', '')
INSERT INTO table1(time, c_int) VALUES (4, 404)
INSERT INTO table1(time, c_text, c_string) VALUES (5, 'Hello, World!', 'Hello, World!')
INSERT INTO table1(time, c_blob) VALUES (6, x'74657374')
SELECT time, sha256(c_text) as "sha256(c_text)", sha256(c_string) as "sha256(c_string)" FROM table1 where time < 6
SELECT time, sha256(c_blob) as "sha256(c_blob)" FROM table1 where time = 6
SELECT sha256(c_int) FROM table1
SELECT sha256(c_text, 'another_arg') FROM table1
SELECT sha256() FROM table1
