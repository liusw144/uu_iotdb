CREATE DATABASE test_fromhex_function
USE test_fromhex_function
CREATE TABLE table1(c_text TEXT FIELD, c_string STRING FIELD, c_int INT32 FIELD)
INSERT INTO table1(time, c_text, c_string) VALUES (1, '68656c6c6f', '68656c6c6f')
INSERT INTO table1(time, c_text, c_string) VALUES (2, 'e4bda0e5a5bd', 'e4bda0e5a5bd')
INSERT INTO table1(time, c_text, c_string) VALUES (3, '', '')
INSERT INTO table1(time, c_int) VALUES (4, 404)
INSERT INTO table1(time, c_text, c_string) VALUES (5, 'not_hex', 'not_hex')
INSERT INTO table1(time, c_text, c_string) VALUES (6, '123', '123')
SELECT time, from_hex(c_text) as "from_hex(c_text)", from_hex(c_string) as "from_hex(c_string)" FROM table1 where time < 5
SELECT from_hex(c_text) FROM table1 WHERE time = 5
SELECT from_hex(c_text) FROM table1 WHERE time = 6
SELECT from_hex(c_int) FROM table1
SELECT from_hex(c_text, 1) FROM table1
SELECT from_hex() FROM table1
