CREATE DATABASE test_frombase64_function
USE test_frombase64_function
CREATE TABLE table1(c_text TEXT FIELD, c_string STRING FIELD, c_int INT32 FIELD)
INSERT INTO table1(time, c_text, c_string) VALUES (1, 'aGVsbG8=', 'aGVsbG8=')
INSERT INTO table1(time, c_text, c_string) VALUES (2, '5L2g5aW9', '5L2g5aW9')
INSERT INTO table1(time, c_text, c_string) VALUES (3, '', '')
INSERT INTO table1(time, c_int) VALUES (4, 404)
INSERT INTO table1(time, c_text, c_string) VALUES (5, 'not_base64', 'not_base64')
INSERT INTO table1(time, c_text, c_string) VALUES (6, 'abc', 'abc')
SELECT time, from_base64(c_text) as "from_base64(c_text)", from_base64(c_string) as "from_base64(c_string)" FROM table1 where time < 5
SELECT from_base64(c_text) FROM table1 WHERE time = 5
SELECT from_base64(c_text) FROM table1 WHERE time = 6
SELECT from_base64(c_int) FROM table1
SELECT from_base64(c_text, 1) FROM table1
