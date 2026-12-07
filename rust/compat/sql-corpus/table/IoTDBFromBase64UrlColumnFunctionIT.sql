CREATE DATABASE test_frombase64url_function_v2
USE test_frombase64url_function_v2
CREATE TABLE table1(c_text TEXT, c_string STRING, c_int INT32)
INSERT INTO table1(time, c_text, c_string) VALUES (1, 'SW9UREIgaXMgZnVuIQ', 'SW9UREIgaXMgZnVuIQ')
INSERT INTO table1(time, c_text, c_string) VALUES (2, '5L2g5aW9LCBll-OCll-OCoSE', '5L2g5aW9LCBll-OCll-OCoSE')
INSERT INTO table1(time, c_text, c_string) VALUES (3, '-_-_', '-_-_')
INSERT INTO table1(time, c_text, c_string) VALUES (4, '', '')
INSERT INTO table1(time, c_int) VALUES (5, 100)
INSERT INTO table1(time, c_text, c_string) VALUES (6, 'YQ', 'YQ')
INSERT INTO table1(time, c_text, c_string) VALUES (7, 'YWI', 'YWI')
INSERT INTO table1(time, c_text, c_string) VALUES (8, 'YWJj', 'YWJj')
INSERT INTO table1(time, c_text, c_string) VALUES (9, 'QXBhY2hlIElvVERCIGlzIGFuIElvVCBuYXRpdmUgZGF0YWJhc2Ugd2l0aCBoaWdoIHBlcmZvcm1hbmNlIGZvciBkYXRhIG1hbmFnZW1lbnQgYW5kIGFuYWx5c2lzLg', 'QXBhY2hlIElvVERCIGlzIGFuIElvVCBuYXRpdmUgZGF0YWJhc2Ugd2l0aCBoaWdoIHBlcmZvcm1hbmNlIGZvciBkYXRhIG1hbmFnZW1lbnQgYW5kIGFuYWx5c2lzLg')
INSERT INTO table1(time, c_text, c_string) VALUES (10, 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_', 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_')
SELECT time, from_base64url(c_text) as "from_base64url(c_text)", from_base64url(c_string) as "from_base64url(c_string)" FROM table1
SELECT from_base64url(c_int) FROM table1
SELECT from_base64url() FROM table1
SELECT from_base64url(c_text, c_string) FROM table1
SELECT from_base64url('aGVsbG8gd29ybG+') FROM table1
SELECT from_base64url('aGVsbG8gd29ybG/') FROM table1
SELECT from_base64url('YWJj=') FROM table1
SELECT from_base64url('aGVsbG8gd29ybG$') FROM table1
SELECT from_base64url('a.b') FROM table1
SELECT from_base64url('YWJjY') FROM table1
