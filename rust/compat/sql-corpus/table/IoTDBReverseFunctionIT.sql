CREATE DATABASE test_reverse_function
USE test_reverse_function
CREATE TABLE table1(c_text TEXT FIELD, c_string STRING FIELD, c_blob BLOB FIELD, c_int INT32 FIELD)
INSERT INTO table1(time, c_text, c_string) VALUES (1, 'hello', 'hello')
INSERT INTO table1(time, c_text, c_string) VALUES (2, '你好, world', '你好, world')
INSERT INTO table1(time, c_text, c_string) VALUES (3, '', '')
INSERT INTO table1(time, c_int) VALUES (4, 404)
INSERT INTO table1(time, c_blob) VALUES (5, x'01020304')
INSERT INTO table1(time, c_blob) VALUES (6, x'')
INSERT INTO table1(time, c_blob) VALUES (7, x'AABBCCDD')
SELECT time, REVERSE(c_text) as "reverse(c_text)", REVERSE(c_string) as "reverse(c_string)" FROM table1 where time < 5
SELECT time, REVERSE(c_blob) as "reverse(c_blob)" FROM table1 where time >= 5
SELECT REVERSE(c_int) FROM table1
SELECT REVERSE(c_text, 'another_arg') FROM table1
SELECT REVERSE() FROM table1
