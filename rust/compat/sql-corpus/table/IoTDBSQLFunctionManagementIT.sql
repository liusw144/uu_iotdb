create function udsf as 'org.apache.iotdb.db.query.udf.example.relational.ContainNull'
show functions
drop function udsf
show functions
show functions
drop function udaf
show functions
create function COS as 'org.apache.iotdb.db.query.udf.example.relational.ContainNull'
create function aVg as 'org.apache.iotdb.db.query.udf.example.relational.ContainNull'
create function udsf as 'org.apache.iotdb.db.query.udf.example.relational.ContainNull'
create function udsf as 'org.apache.iotdb.db.query.udf.example.relational.ContainNull'
create function udsf as 'org.apache.iotdb.db.query.udf.example.relational.ContainNull123'
show functions
create function udsf as 'org.apache.iotdb.db.query.udf.example.relational.ContainNull'
drop function udsf
drop function udsf
drop function udsf
drop function abs
CREATE DATABASE db
USE db
CREATE TABLE table0 (device string TAG, s1 INT32)
INSERT INTO table0 (time, device, s1) VALUES (1, 'd1', -10)
SELECT time, ABS(s1) FROM table0
DROP DATABASE db
