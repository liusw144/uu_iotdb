CREATE DATABASE test_predicate_conversion
USE test_predicate_conversion
CREATE TABLE PredicateTestTable(int32_col INT32, int64_col INT64)
INSERT INTO PredicateTestTable(time, int32_col, int64_col) VALUES(1, 20, 20)
INSERT INTO PredicateTestTable(time, int32_col, int64_col) VALUES(2, 29, 29)
INSERT INTO PredicateTestTable(time, int32_col, int64_col) VALUES(3, 30, 30)
INSERT INTO PredicateTestTable(time, int32_col, int64_col) VALUES(4, 31, 31)
INSERT INTO PredicateTestTable(time, int64_col) VALUES(5, 35)
INSERT INTO PredicateTestTable(time, int32_col) VALUES(6, 35)
INSERT INTO PredicateTestTable(time, int32_col, int64_col) VALUES(7, null, null)
INSERT INTO PredicateTestTable(time, int32_col, int64_col) VALUES(8, 1000, 1000)
INSERT INTO PredicateTestTable(time, int32_col, int64_col) VALUES(9, -29, -29)
INSERT INTO PredicateTestTable(time, int32_col, int64_col) VALUES(10, -30, -30)
SELECT time, int32_col FROM PredicateTestTable WHERE int32_col >= 29.1 ORDER BY time
SELECT time, int32_col FROM PredicateTestTable WHERE int32_col > 29.1 ORDER BY time
SELECT time, int32_col FROM PredicateTestTable WHERE int32_col <= 29.1 ORDER BY time
SELECT time, int32_col FROM PredicateTestTable WHERE int32_col < 29.1 ORDER BY time
SELECT time, int32_col FROM PredicateTestTable WHERE int32_col = 29.1 ORDER BY time
SELECT time, int32_col FROM PredicateTestTable WHERE int32_col != 29.1 ORDER BY time
SELECT time, int32_col FROM PredicateTestTable WHERE int32_col <= -29.1 ORDER BY time
SELECT time, int32_col FROM PredicateTestTable WHERE int32_col >= -29.1 ORDER BY time
SELECT time, int64_col FROM PredicateTestTable WHERE int64_col >= 29.1 ORDER BY time
SELECT time, int64_col FROM PredicateTestTable WHERE int64_col > 29.1 ORDER BY time
SELECT time, int64_col FROM PredicateTestTable WHERE int64_col <= 29.1 ORDER BY time
SELECT time, int64_col FROM PredicateTestTable WHERE int64_col < 29.1 ORDER BY time
SELECT time, int64_col FROM PredicateTestTable WHERE int64_col = 29.1 ORDER BY time
SELECT time, int64_col FROM PredicateTestTable WHERE int64_col != 29.1 ORDER BY time
SELECT time, int64_col FROM PredicateTestTable WHERE int64_col <= -29.1 ORDER BY time
SELECT time, int64_col FROM PredicateTestTable WHERE int64_col >= -29.1 ORDER BY time
SELECT time, int32_col FROM PredicateTestTable WHERE int32_col >= 3.0E9 ORDER BY time
SELECT time, int32_col FROM PredicateTestTable WHERE int32_col <= 3.0E9 ORDER BY time
SELECT time, int64_col FROM PredicateTestTable WHERE int64_col >= 1.0E19 ORDER BY time
SELECT time, int64_col FROM PredicateTestTable WHERE int64_col <= 1.0E19 ORDER BY time
