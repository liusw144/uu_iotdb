CREATE DATABASE IF NOT EXISTS test_cli_json; USE test_cli_json; CREATE TABLE IF NOT EXISTS t1(id STRING TAG, v FLOAT FIELD); INSERT INTO t1 VALUES(1000, 'd1', 1.0)
EXPLAIN (FORMAT JSON) SELECT time,id,v FROM test_cli_json.t1
EXPLAIN ANALYZE (FORMAT JSON) SELECT time,id,v FROM test_cli_json.t1
Explain Analyze
Explain Analyze
