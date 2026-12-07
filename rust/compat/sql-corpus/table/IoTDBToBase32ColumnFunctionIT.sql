CREATE DATABASE test_to_base32_function
USE test_to_base32_function
CREATE TABLE table1(c_text TEXT, c_string STRING, c_blob BLOB, c_int INT32)
INSERT INTO table1(time, c_text, c_string, c_blob) VALUES (1, 'Hello, IoTDB!', 'Hello, IoTDB!', X'48656c6c6f2c20496f54444221')
INSERT INTO table1(time, c_text, c_string, c_blob) VALUES (2, '你好,世界', '你好,世界', X'e4bda0e5a5bd2ce4b896e7958c')
INSERT INTO table1(time, c_text, c_string, c_blob) VALUES (3, '', '', X'')
INSERT INTO table1(time, c_int) VALUES (4, 100)
INSERT INTO table1(time, c_blob) VALUES (5, X'66')
INSERT INTO table1(time, c_blob) VALUES (6, X'666f')
INSERT INTO table1(time, c_blob) VALUES (7, X'666f6f')
INSERT INTO table1(time, c_blob) VALUES (8, X'666f6f62')
INSERT INTO table1(time, c_blob) VALUES (9, X'666f6f6261')
SELECT time, to_base32(c_text) as "to_base32(c_text)", to_base32(c_string) as "to_base32(c_string)", to_base32(c_blob) as "to_base32(c_blob)" FROM table1
SELECT to_base32(c_int) FROM table1
SELECT to_base32() FROM table1
SELECT to_base32(c_text, c_blob) FROM table1
