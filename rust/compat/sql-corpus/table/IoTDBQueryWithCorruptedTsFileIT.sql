CREATE DATABASE test_corrupted_read_tsfile
USE test_corrupted_read_tsfile
CREATE TABLE corrupt_table(device_id STRING TAG, s1 INT64 FIELD, s2 INT64 FIELD)
FLUSH
USE test_corrupted_read_tsfile
SELECT * FROM corrupt_table ORDER BY time
