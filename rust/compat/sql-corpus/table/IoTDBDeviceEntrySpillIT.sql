CREATE DATABASE spill_test
CREATE TABLE spill_test.device_data (tag1 STRING TAG, tag2 STRING TAG, value INT32 FIELD)
INSERT INTO spill_test.device_data(tag1, tag2, time, value) VALUES ('a', 'x', 1, 10), ('a', 'x', 2, 20), ('b', 'y', 1, 30), ('c', 'z', 1, 40)
SELECT tag1, tag2, value FROM spill_test.device_data
SELECT * FROM spill_test.device_data WHERE time >= 1 AND time < 3
SELECT time, value FROM spill_test.device_data WHERE time >= 1 AND time < 3
SELECT tag1, tag2, value FROM spill_test.device_data WHERE time >= 1 AND time < 3 AND value > 10
SELECT * FROM spill_test.device_data WHERE time >= 1 AND time < 3 LIMIT 2
SELECT * FROM spill_test.device_data WHERE time >= 1 AND time < 3 ORDER BY time ASC
SELECT * FROM spill_test.device_data WHERE time >= 1 AND time < 3 ORDER BY tag1, time
SELECT count(value) FROM spill_test.device_data
SELECT tag1, count(*) FROM spill_test.device_data GROUP BY tag1
SELECT tag1, tag2, count(*), sum(value) FROM spill_test.device_data GROUP BY tag1, tag2
SELECT date_bin(1ms, time), count(*) FROM spill_test.device_data GROUP BY date_bin(1ms, time)
SELECT count(*) FROM spill_test.device_data WHERE tag1 = 'a' OR tag2 = 'x'
