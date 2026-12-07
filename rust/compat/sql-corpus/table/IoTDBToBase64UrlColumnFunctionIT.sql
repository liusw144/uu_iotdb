CREATE DATABASE test_tobase64url_function
USE test_tobase64url_function
CREATE TABLE table1(c_text TEXT, c_string STRING, c_blob BLOB, c_int INT32)
INSERT INTO table1(time, c_text, c_string, c_blob) VALUES (1, 'hello world', 'hello world', X'68656c6c6f20776f726c64')
INSERT INTO table1(time, c_text, c_string, c_blob) VALUES (2, '你好, IoTDB!', '你好, IoTDB!', X'e4bda0e5a5bd2c20496f54444221')
INSERT INTO table1(time, c_blob) VALUES (3, X'fbffbf')
INSERT INTO table1(time, c_text, c_string, c_blob) VALUES (4, '', '', X'')
INSERT INTO table1(time, c_int) VALUES (5, 100)
SELECT time, to_base64url(c_text) as "to_base64url(c_text)", to_base64url(c_string) as "to_base64url(c_string)" , to_base64url(c_blob) as "to_base64url(c_blob)" FROM table1
SELECT to_base64url(c_int) FROM table1
SELECT to_base64url() FROM table1
SELECT to_base64url(c_text, c_string) FROM table1
