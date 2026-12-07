CREATE DATABASE test_from_base32_function
USE test_from_base32_function
CREATE TABLE table1(c_text TEXT, c_string STRING, c_int INT32)
INSERT INTO table1(time, c_text, c_string) VALUES (1, 'JBCGC3LFN5ZGIIDUNBSSA3LSEI======', 'JBCGC3LFN5ZGIIDUNBSSA3LSEI======')
INSERT INTO table1(time, c_text, c_string) VALUES (2, '2W4V625443J56W4S4E73H5BUMM4A======', '2W4V625443J56W4S4E73H5BUMM4A======')
INSERT INTO table1(time, c_text, c_string) VALUES (3, '', '')
INSERT INTO table1(time, c_int) VALUES (4, 100)
INSERT INTO table1(time, c_text, c_string) VALUES (5, 'MY======', 'MY======')
INSERT INTO table1(time, c_text, c_string) VALUES (6, 'MZXQ====', 'MZXQ====')
INSERT INTO table1(time, c_text, c_string) VALUES (7, 'MZXW6===', 'MZXW6===')
INSERT INTO table1(time, c_text, c_string) VALUES (8, 'MZXW6YQ=', 'MZXW6YQ=')
INSERT INTO table1(time, c_text, c_string) VALUES (9, 'MZXW6YQB', 'MZXW6YQB')
INSERT INTO table1(time, c_text, c_string) VALUES (10, 'MZXW6', 'MZXW6')
INSERT INTO table1(time, c_text, c_string) VALUES (11, 'mzxw6', 'mzxw6')
SELECT time, from_base32(c_text) as "from_base32(c_text)", from_base32(c_string) as "from_base32(c_string)" FROM table1
SELECT from_base32(c_int) FROM table1
SELECT from_base32() FROM table1
SELECT from_base32(c_text, c_string) FROM table1
SELECT from_base32('JBCGC3LFN5ZGIIDUNBSSA3LSE0==') FROM table1
SELECT from_base32('JBCGC3LFN5ZGIIDUNBSSA3LSE1==') FROM table1
SELECT from_base32('JBCGC3LFN5ZGIIDUNBSSA3LSE8==') FROM table1
SELECT from_base32('JBCGC3LFN5ZGIIDUNBSSA3LSE9==') FROM table1
SELECT from_base32('MZXW6YQ-') FROM table1
SELECT from_base32('MZXW6=Q=') FROM table1
