CREATE DATABASE test
USE test
CREATE TABLE test_table(id STRING TAG, name STRING FIELD, value DOUBLE FIELD, int_value INT32 FIELD, long_value INT64 FIELD)
INSERT INTO test_table VALUES (2025-01-01T00:00:00, '1', 'Alice', 100.5, 10, 1000)
INSERT INTO test_table VALUES (2025-01-01T00:01:00, '2', 'Bob', 200.3, 20, 2000)
INSERT INTO test_table VALUES (2025-01-01T00:02:00, '3', 'Charlie', 300.7, 30, 3000)
USE test
SELECT * FROM test_table WHERE int_value = ?
USE test
SELECT * FROM test_table WHERE name = ?
USE test
SELECT * FROM test_table WHERE id = ? AND value < ?
USE test
SELECT * FROM test_table WHERE id = ?
USE test
SELECT * FROM test_table WHERE value > ?
USE test
SELECT * FROM test_table WHERE long_value = ?
USE test
SELECT * FROM test_table WHERE value < ?
USE test
CREATE TABLE bool_table(flag BOOLEAN FIELD)
INSERT INTO bool_table VALUES (2025-01-01T00:00:00, true)
INSERT INTO bool_table VALUES (2025-01-01T00:01:00, false)
SELECT * FROM bool_table WHERE flag = ?
USE test
SELECT * FROM test_table WHERE name = ?
USE test
CREATE TABLE blob_table(data BLOB FIELD)
INSERT INTO blob_table VALUES (2025-01-01T00:00:00, X'010203')
SELECT data FROM blob_table WHERE data = ?
USE test
SELECT id, name, value, int_value, long_value FROM test_table WHERE id = ?
USE test
SELECT id, name, value FROM test_table WHERE id = ? AND value > ?
USE test
CREATE TABLE insert_test(id INT32 FIELD, name STRING FIELD)
INSERT INTO insert_test VALUES (?, ?, ?)
SELECT * FROM insert_test WHERE id = 100
USE test
SELECT COUNT(*) as cnt FROM test_table WHERE value > ?
USE test
SELECT * FROM test_table WHERE id = ?
USE test
SELECT * FROM test_table WHERE id = ?
SELECT COUNT(*) as cnt FROM test_table WHERE value > ?
USE test
CREATE TABLE all_types_table(bool_col BOOLEAN FIELD, int32_col INT32 FIELD, int64_col INT64 FIELD, float_col FLOAT FIELD, double_col DOUBLE FIELD, text_col TEXT FIELD, string_col STRING FIELD, timestamp_col TIMESTAMP FIELD, date_col DATE FIELD, blob_col BLOB FIELD)
INSERT INTO all_types_table VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
SELECT * FROM all_types_table WHERE bool_col = ? AND int32_col = ? AND int64_col = ? AND float_col = ? AND double_col = ? AND text_col = ? AND string_col = ? AND timestamp_col = ? AND date_col = CAST(? AS DATE) AND blob_col = ?
