CREATE DATABASE db
USE db
create table normal(device_id STRING TAG, s1 INT32 FIELD, s2 INT64 FIELD, s3 FLOAT FIELD, s4 DOUBLE FIELD, s5 BOOLEAN FIELD, s6 STRING FIELD)
INSERT INTO normal(time, device_id ,s1) values(0, 'd1', 0)
INSERT INTO normal(time, device_id ,s1) values(1, 'd1', 1)
INSERT INTO normal(time, device_id ,s1) values(2, 'd1', 2)
INSERT INTO normal(time, device_id ,s1) values(3, 'd1', 3)
INSERT INTO normal(time, device_id ,s2) values(0, 'd1', 0)
INSERT INTO normal(time, device_id ,s2) values(1, 'd1', 1)
INSERT INTO normal(time, device_id ,s2) values(2, 'd1', 2)
INSERT INTO normal(time, device_id ,s2) values(3, 'd1', 3)
INSERT INTO normal(time, device_id ,s3) values(0, 'd1', 0)
INSERT INTO normal(time, device_id ,s3) values(1, 'd1', 1)
INSERT INTO normal(time, device_id ,s3) values(2, 'd1', 2.7)
INSERT INTO normal(time, device_id ,s3) values(3, 'd1', 3.33)
INSERT INTO normal(time, device_id ,s4) values(0, 'd1', 0)
INSERT INTO normal(time, device_id ,s4) values(1, 'd1', 1.0)
INSERT INTO normal(time, device_id ,s4) values(2, 'd1', 2.7)
INSERT INTO normal(time, device_id ,s4) values(3, 'd1', 3.33)
INSERT INTO normal(time, device_id ,s5) values(0, 'd1', false)
INSERT INTO normal(time, device_id ,s5) values(1, 'd1', false)
INSERT INTO normal(time, device_id ,s5) values(2, 'd1', true)
INSERT INTO normal(time, device_id ,s5) values(3, 'd1', true)
INSERT INTO normal(time, device_id ,s6) values(0, 'd1', '10000')
INSERT INTO normal(time, device_id ,s6) values(1, 'd1', 3)
INSERT INTO normal(time, device_id ,s6) values(2, 'd1', 'TRue')
INSERT INTO normal(time, device_id ,s6) values(3, 'd1', 'faLse')
flush
create table special(device_id STRING TAG, s1 INT32 FIELD, s2 INT64 FIELD, s3 FLOAT FIELD, s4 DOUBLE FIELD, s5 BOOLEAN FIELD, s6 STRING FIELD)
INSERT INTO special(Time, device_id ,s2) values(1, 'd1', 2147483648)
INSERT INTO special(Time, device_id ,s3) values(1, 'd1', 2147483648.0)
INSERT INTO special(Time, device_id ,s3) values(2, 'd1', 2e38)
INSERT INTO special(Time, device_id ,s4) values(1, 'd1', 4e50)
INSERT INTO special(Time, device_id ,s6) values(1, 'd1', 'test')
INSERT INTO special(Time, device_id ,s6) values(2, 'd1', '1.1')
INSERT INTO special(Time, device_id ,s6) values(3, 'd1', '4e60')
INSERT INTO special(Time, device_id ,s6) values(4, 'd1', '4e60000')
flush
create table dateType(device_id STRING TAG, s1 DATE FIELD, s2 TIMESTAMP FIELD)
INSERT INTO dateType(Time,device_id, s1, s2) values(1,'d1', '9999-12-31', 253402271999999)
INSERT INTO dateType(Time,device_id, s1, s2) values(2,'d1', '1000-01-01', -30610224000000)
select Time, CAST(s1 AS INT32) as cast_s1 from normal where device_id='d1'
select Time, CAST(s1 AS INT64) as cast_s1 from normal where device_id='d1'
select Time, CAST(s1 AS FLOAT) as cast_s1 from normal where device_id='d1'
select Time, CAST(s1 AS DOUBLE) as cast_s1 from normal where device_id='d1'
select Time, CAST(s1 AS BOOLEAN) as cast_s1 from normal where device_id='d1'
select Time, CAST(s1 AS STRING) as cast_s1 from normal where device_id='d1'
select Time, CAST(s2 AS INT32) as cast_s2 from normal where device_id='d1'
select Time, CAST(s2 AS INT64) as cast_s2 from normal where device_id='d1'
select Time, CAST(s2 AS FLOAT) as cast_s2 from normal where device_id='d1'
select Time, CAST(s2 AS DOUBLE) as cast_s2 from normal where device_id='d1'
select Time, CAST(s2 AS BOOLEAN) as cast_s2 from normal where device_id='d1'
select Time, CAST(s2 AS STRING) as cast_s2 from normal where device_id='d1'
select Time, CAST(s3 AS INT32) as cast_s3 from normal where device_id='d1'
select Time, CAST(s3 AS INT64) as cast_s3 from normal where device_id='d1'
select Time, CAST(s3 AS FLOAT) as cast_s3 from normal where device_id='d1'
select Time, CAST(s3 AS DOUBLE) as cast_s3 from normal where device_id='d1'
select Time, CAST(s3 AS BOOLEAN) as cast_s3 from normal where device_id='d1'
select Time, CAST(s3 AS STRING) as cast_s3 from normal where device_id='d1'
select Time, CAST(s4 AS INT32) as cast_s4 from normal where device_id='d1'
select Time, CAST(s4 AS INT64) as cast_s4 from normal where device_id='d1'
select Time, CAST(s4 AS FLOAT) as cast_s4 from normal where device_id='d1'
select Time, CAST(s4 AS DOUBLE) as cast_s4 from normal where device_id='d1'
select Time, CAST(s4 AS BOOLEAN) as cast_s4 from normal where device_id='d1'
select Time, CAST(s4 AS STRING) as cast_s4 from normal where device_id='d1'
select Time, CAST(s5 AS INT32) as cast_s5 from normal where device_id='d1'
select Time, CAST(s5 AS INT64) as cast_s5 from normal where device_id='d1'
select Time, CAST(s5 AS FLOAT) as cast_s5 from normal where device_id='d1'
select Time, CAST(s5 AS DOUBLE) as cast_s5 from normal where device_id='d1'
select Time, CAST(s5 AS BOOLEAN) as cast_s5 from normal where device_id='d1'
select Time, CAST(s5 AS STRING) as cast_s5 from normal where device_id='d1'
select Time, CAST(s6 AS INT32) as cast_s6 from normal where device_id='d1' and Time < 2
select Time, CAST(s6 AS INT64) as cast_s6 from normal where device_id='d1' and Time < 2
select Time, CAST(s6 AS FLOAT) as cast_s6 from normal where device_id='d1' and Time < 2
select Time, CAST(s6 AS DOUBLE) as cast_s6 from normal where device_id='d1' and Time < 2
select Time, CAST(s6 AS BOOLEAN) as cast_s6 from normal where device_id='d1' and Time >= 2
select Time, CAST(s6 AS STRING) as cast_s6 from normal where device_id='d1'
select Time, TRY_CAST(s1 AS INT32) as cast_s1 from normal where device_id='d1'
select Time, TRY_CAST(s1 AS INT64) as cast_s1 from normal where device_id='d1'
select Time, TRY_CAST(s1 AS FLOAT) as cast_s1 from normal where device_id='d1'
select Time, TRY_CAST(s1 AS DOUBLE) as cast_s1 from normal where device_id='d1'
select Time, TRY_CAST(s1 AS BOOLEAN) as cast_s1 from normal where device_id='d1'
select Time, TRY_CAST(s1 AS STRING) as cast_s1 from normal where device_id='d1'
select Time, TRY_CAST(s2 AS INT32) as cast_s2 from normal where device_id='d1'
select Time, TRY_CAST(s2 AS INT64) as cast_s2 from normal where device_id='d1'
select Time, TRY_CAST(s2 AS FLOAT) as cast_s2 from normal where device_id='d1'
select Time, TRY_CAST(s2 AS DOUBLE) as cast_s2 from normal where device_id='d1'
select Time, TRY_CAST(s2 AS BOOLEAN) as cast_s2 from normal where device_id='d1'
select Time, TRY_CAST(s2 AS STRING) as cast_s2 from normal where device_id='d1'
select Time, TRY_CAST(s3 AS INT32) as cast_s3 from normal where device_id='d1'
select Time, TRY_CAST(s3 AS INT64) as cast_s3 from normal where device_id='d1'
select Time, TRY_CAST(s3 AS FLOAT) as cast_s3 from normal where device_id='d1'
select Time, TRY_CAST(s3 AS DOUBLE) as cast_s3 from normal where device_id='d1'
select Time, TRY_CAST(s3 AS BOOLEAN) as cast_s3 from normal where device_id='d1'
select Time, TRY_CAST(s3 AS STRING) as cast_s3 from normal where device_id='d1'
select Time, TRY_CAST(s4 AS INT32) as cast_s4 from normal where device_id='d1'
select Time, TRY_CAST(s4 AS INT64) as cast_s4 from normal where device_id='d1'
select Time, TRY_CAST(s4 AS FLOAT) as cast_s4 from normal where device_id='d1'
select Time, TRY_CAST(s4 AS DOUBLE) as cast_s4 from normal where device_id='d1'
select Time, TRY_CAST(s4 AS BOOLEAN) as cast_s4 from normal where device_id='d1'
select Time, TRY_CAST(s4 AS STRING) as cast_s4 from normal where device_id='d1'
select Time, TRY_CAST(s5 AS INT32) as cast_s5 from normal where device_id='d1'
select Time, TRY_CAST(s5 AS INT64) as cast_s5 from normal where device_id='d1'
select Time, TRY_CAST(s5 AS FLOAT) as cast_s5 from normal where device_id='d1'
select Time, TRY_CAST(s5 AS DOUBLE) as cast_s5 from normal where device_id='d1'
select Time, TRY_CAST(s5 AS BOOLEAN) as cast_s5 from normal where device_id='d1'
select Time, TRY_CAST(s5 AS STRING) as cast_s5 from normal where device_id='d1'
select Time, TRY_CAST(s6 AS INT32) as cast_s6 from normal where device_id='d1' and Time < 2
select Time, TRY_CAST(s6 AS INT64) as cast_s6 from normal where device_id='d1' and Time < 2
select Time, TRY_CAST(s6 AS FLOAT) as cast_s6 from normal where device_id='d1' and Time < 2
select Time, TRY_CAST(s6 AS DOUBLE) as cast_s6 from normal where device_id='d1' and Time < 2
select Time, TRY_CAST(s6 AS BOOLEAN) as cast_s6 from normal where device_id='d1' and Time >= 2
select Time, TRY_CAST(s6 AS STRING) as cast_s6 from normal where device_id='d1'
USE db
select CAST(s2 AS INT32) from special where device_id='d1'
select TRY_CAST(s2 AS INT32) from special where device_id='d1'
USE db
select CAST(s3 AS INT32) from special where device_id='d1'
USE db
select CAST(s3 AS INT64) from special where device_id='d1'
select TRY_CAST(s3 AS INT32) from special where device_id='d1'
USE db
select CAST(s4 AS INT32) from special where device_id='d1'
USE db
select CAST(s4 AS INT64) from special where device_id='d1'
USE db
select CAST(s4 AS Float) from special where device_id='d1'
select TRY_CAST(s4 AS Float) from special where device_id='d1'
USE db
select CAST(s6 AS INT32) from special where device_id='d1' and time = 1
select CAST(s6 AS INT32) from special where device_id='d1' and time = 2
select CAST(s6 AS INT64) from special where device_id='d1' and time = 1
select CAST(s6 AS INT64) from special where device_id='d1' and time = 2
select CAST(s6 AS FLOAT) from special where device_id='d1' and time=3
select CAST(s6 AS FLOAT) from special where device_id='d1' and time=1
select CAST(s6 AS DOUBLE) from special where device_id='d1' and time = 1
select CAST(s6 AS DOUBLE) from special where device_id='d1' and time = 4
select CAST(s6 AS BOOLEAN) from special where device_id='d1' and time = 1
select TRY_CAST(s6 AS INT32) from special where device_id='d1' and time = 1
