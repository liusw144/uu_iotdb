CREATE DATABASE test_tohex_function
USE test_tohex_function
CREATE TABLE table1(c_text TEXT FIELD, c_string STRING FIELD, c_blob BLOB FIELD, c_int INT32 FIELD)
INSERT INTO table1(time, c_text, c_string) VALUES (1, 'hello', 'hello')
INSERT INTO table1(time, c_text, c_string) VALUES (2, '你好', '你好')
INSERT INTO table1(time, c_text, c_string) VALUES (3, '', '')
INSERT INTO table1(time, c_int) VALUES (4, 404)
INSERT INTO table1(time, c_text, c_string) VALUES (5, 'Hello, World!', 'Hello, World!')
INSERT INTO table1(time, c_blob) VALUES (6, x'74657374')
SELECT time, to_hex(c_text) as "to_hex(c_text)", to_hex(c_string) as "to_hex(c_string)" FROM table1 where time < 6
SELECT time, to_hex(c_blob) as "to_hex(c_blob)" FROM table1 where time = 6
SELECT time, CAST(from_hex(to_hex(c_text)) AS TEXT) as roundtrip_result FROM table1 where time in (1, 2, 3, 5)
SELECT to_hex(c_int) FROM table1
SELECT to_hex(c_text, 1) FROM table1
SELECT to_hex() FROM table1
