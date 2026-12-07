CREATE DATABASE test_length_function
USE test_length_function
CREATE TABLE table1(c_text TEXT FIELD, c_string STRING FIELD, c_blob BLOB FIELD, c_int INT32 FIELD)
INSERT INTO table1(time, c_text, c_string, c_blob) VALUES (1, 'hello', 'hello', X'68656C6C6F')
INSERT INTO table1(time, c_text, c_string, c_blob) VALUES (2, '你好', '你好', X'e4bda0e5a5bd')
INSERT INTO table1(time, c_text, c_string, c_blob) VALUES (3, '', '', X'')
INSERT INTO table1(time, c_int) VALUES (4, 404)
SELECT time, length(c_text) as "length(c_text)", length(c_string) as "length(c_string)" FROM table1
SELECT time, length(c_blob) as "length(c_blob)" FROM table1
SELECT length(c_int) FROM table1
SELECT length(c_text, 1) FROM table1
