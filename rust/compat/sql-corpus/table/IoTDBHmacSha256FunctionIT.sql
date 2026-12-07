CREATE DATABASE test_hmac_sha256_function
USE test_hmac_sha256_function
CREATE TABLE HmacTestTable(data_string STRING, data_text TEXT, data_blob BLOB, key_string STRING, key_text TEXT, key_blob BLOB, int_col INT32)
INSERT INTO HmacTestTable(time, data_string, key_string) VALUES(1, 'Hello IoTDB', 'secret_key')
INSERT INTO HmacTestTable(time, data_text, key_text) VALUES(2, 'Another test message', 'another_key')
INSERT INTO HmacTestTable(time, data_blob) VALUES(3, X'48656C6C6F20496F544442')
INSERT INTO HmacTestTable(time, data_text, key_text) VALUES(4, '你好世界', '这是一个密钥')
INSERT INTO HmacTestTable(time, data_string, key_string) VALUES(5, '', 'some_key')
INSERT INTO HmacTestTable(time, data_string, key_string) VALUES(6, 'some_data', '')
INSERT INTO HmacTestTable(time, data_string, key_string) VALUES(7, null, 'some_key')
INSERT INTO HmacTestTable(time, data_string, key_string) VALUES(8, 'some_data', null)
INSERT INTO HmacTestTable(time, int_col, key_string, key_blob) VALUES (9, 123, 'key_for_int', X'deadbeef')
INSERT INTO HmacTestTable(time, data_string, int_col) VALUES (10, 'data_for_int_key', 456)
SELECT time, hmac_sha256(data_string, key_string) as "hmac_sha256(data_string, key_string)" FROM HmacTestTable WHERE time = 1
SELECT time, hmac_sha256(data_text, key_text) as "hmac_sha256(data_text, key_text)" FROM HmacTestTable WHERE time = 2
SELECT time, hmac_sha256(data_text, key_text) as "hmac_sha256(data_text, key_text)" FROM HmacTestTable WHERE time = 4
SELECT hmac_sha256('Hello IoTDB', 'secret_key') as "hmac_sha256('Hello IoTDB', 'secret_key')" from HmacTestTable where time = 1
SELECT hmac_sha256(data_blob, 'secret_key') as "hmac_sha256(data_blob, 'secret_key')" FROM HmacTestTable WHERE time = 3
SELECT time, hmac_sha256(data_string, key_string) as "hmac_sha256(data_string, key_string)" FROM HmacTestTable WHERE time IN (5, 7, 8) ORDER BY time
SELECT hmac_sha256() from HmacTestTable
SELECT hmac_sha256(data_string) from HmacTestTable
SELECT hmac_sha256(data_string, key_string, 'extra') from HmacTestTable
SELECT hmac_sha256(int_col, key_string) FROM HmacTestTable WHERE time = 9
SELECT hmac_sha256(data_string, int_col) FROM HmacTestTable WHERE time = 10
SELECT hmac_sha256(data_string, key_string) FROM HmacTestTable WHERE time = 6
SELECT hmac_sha256('some_data', '') FROM HmacTestTable
