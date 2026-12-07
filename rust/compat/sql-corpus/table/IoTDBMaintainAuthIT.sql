CREATE DATABASE test
USE test
CREATE TABLE table1(device_id STRING TAG, s1 INT32 FIELD)
INSERT INTO table1(time,device_id,s1) values(1, 'd1', 1)
GRANT SELECT ON TABLE table1 TO USER user1
explain select * from test.table1
explain select * from test.table1
Explain Analyze
explain analyze select * from test.table1
explain analyze verbose select * from test.table1
explain analyze select * from test.table1
explain analyze verbose select * from test.table1
SHOW CURRENT_SQL_DIALECT
SHOW CURRENT_USER
SHOW VERSION
SHOW CURRENT_TIMESTAMP
SHOW VARIABLES
SHOW CLUSTER_ID
FLUSH
CLEAR CACHE
SET CONFIGURATION query_timeout_threshold='100000'
show queries
kill query '20250206_093300_00001_1'
LOAD CONFIGURATION
SET SYSTEM TO RUNNING
START REPAIR DATA
STOP REPAIR DATA
create function udsf as 'org.apache.iotdb.db.query.udf.example.relational.ContainNull'
create function udsf as 'org.apache.iotdb.db.query.udf.example.relational.ContainNull'
SHOW FUNCTIONS
SHOW FUNCTIONS
drop function udsf
drop function udsf
