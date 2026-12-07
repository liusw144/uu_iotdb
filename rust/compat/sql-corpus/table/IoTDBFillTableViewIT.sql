CREATE DATABASE root.test
CREATE ALIGNED TIMESERIES root.test.table1.d1(s1 INT32, s2 INT64, s3 FLOAT, s4 DOUBLE, s5 BOOLEAN, s6 TEXT, s7 STRING, s8 BLOB, s9 TIMESTAMP, s10 DATE)
INSERT INTO root.test.table1.d1(time,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) aligned values(1, 1, 11, 1.1, 11.1, true, 'text1', 'string1', X'cafebabe01', 1, '2024-10-01')
INSERT INTO root.test.table1.d1(time,s1,s2,s3,s4,s5) aligned values(2, 2, 22, 2.2, 22.2, false)
INSERT INTO root.test.table1.d1(time,s6,s7,s8,s9,s10) aligned values(3, 'text3', 'string3', X'cafebabe03', 3, '2024-10-03')
INSERT INTO root.test.table1.d1(time,s6,s7,s8,s9,s10) aligned values(4, 'text4', 'string4', X'cafebabe04', 4, '2024-10-04')
INSERT INTO root.test.table1.d1(time,s1,s2,s3,s4,s5) aligned values(5, 5, 55, 5.5, 55.5, false)
flush
INSERT INTO root.test.table1.d1(time,s1,s2,s3,s4,s5) aligned values(7, 7, 77, 7.7, 77.7, true)
INSERT INTO root.test.table1.d1(time,s6,s7,s8,s9,s10) aligned values(8, 'text8', 'string8', X'cafebabe08', 8, '2024-10-08')
CREATE ALIGNED TIMESERIES root.test.table2.shanghai.d1(s1 INT32, s2 INT64)
CREATE ALIGNED TIMESERIES root.test.table2.shanghai.d2(s1 INT32, s2 INT64)
CREATE ALIGNED TIMESERIES root.test.table2.beijing.d1(s1 INT32, s2 INT64)
CREATE ALIGNED TIMESERIES root.test.table2.beijing.d2(s1 INT32, s2 INT64)
INSERT INTO root.test.table2.shanghai.d1(time,s2) aligned values(1, 02111)
INSERT INTO root.test.table2.shanghai.d1(time,s1) aligned values(2, 0212)
INSERT INTO root.test.table2.beijing.d1(time,s2) aligned values(1, 01011)
INSERT INTO root.test.table2.beijing.d1(time,s1) aligned values(2, 0102)
INSERT INTO root.test.table2.beijing.d1(time,s1) aligned values(3, 0103)
INSERT INTO root.test.table2.beijing.d1(time,s1) aligned values(4, 0104)
INSERT INTO root.test.table2.beijing.d2(time,s1) aligned values(1, 0101)
INSERT INTO root.test.table2.beijing.d2(time,s2) aligned values(2, 01022)
INSERT INTO root.test.table2.beijing.d2(time,s2) aligned values(3, 01033)
INSERT INTO root.test.table2.beijing.d2(time,s2) aligned values(4, 01044)
CREATE ALIGNED TIMESERIES root.test.table3.shanghai.d1(s1 INT32, s2 INT64)
CREATE ALIGNED TIMESERIES root.test.table3.beijing.d1(s1 INT32, s2 INT64)
CREATE ALIGNED TIMESERIES root.test.table3.beijing.d2(s1 INT32, s2 INT64)
INSERT INTO root.test.table3.shanghai.d1(time,s2) aligned values(1, 02111)
INSERT INTO root.test.table3.shanghai.d1(time,s1) aligned values(2, 0212)
INSERT INTO root.test.table3.beijing.d1(time,s2) aligned values(1, 01011)
INSERT INTO root.test.table3.beijing.d1(time,s1) aligned values(2, 0102)
INSERT INTO root.test.table3.beijing.d1(time,s1,s2) aligned values(3, 0103,01033)
INSERT INTO root.test.table3.beijing.d1(time,s1) aligned values(4, 0104)
INSERT INTO root.test.table3.beijing.d2(time,s1) aligned values(1, 0101)
INSERT INTO root.test.table3.beijing.d2(time,s2) aligned values(2, 01022)
INSERT INTO root.test.table3.beijing.d2(time,s1,s2) aligned values(3, 0103, 01033)
INSERT INTO root.test.table3.beijing.d2(time,s2) aligned values(4, 01044)
CREATE DATABASE test
USE test
CREATE VIEW table1(device_id STRING TAG, s1 INT32 FIELD, s2 INT64 FIELD, s3 FLOAT FIELD, s4 DOUBLE FIELD, s5 BOOLEAN FIELD, s6 TEXT FIELD, s7 STRING FIELD, s8 BLOB FIELD, s9 TIMESTAMP FIELD, s10 DATE FIELD) as root.test.table1.**
CREATE VIEW table2(city STRING TAG, device_id STRING TAG, s1 INT32 FIELD, s2 INT64 FIELD) as root.test.table2.**
CREATE VIEW table3(city STRING TAG, device_id STRING TAG, s1 INT32 FIELD, s2 INT64 FIELD) as root.test.table3.**
select * from table1 FILL METHOD PREVIOUS
select * from table1 WHERE time > 1 FILL METHOD PREVIOUS
select * from table1 WHERE time > 1 and time < 8 and s2 > 22 FILL METHOD PREVIOUS
select * from table1 FILL METHOD PREVIOUS TIME_BOUND 2ms
select * from table1 FILL METHOD PREVIOUS TIME_BOUND 2ms TIME_COLUMN 1
select * from table1 FILL METHOD PREVIOUS TIME_BOUND 2ms TIME_COLUMN 11
select * from table1 FILL METHOD PREVIOUS TIME_BOUND 2ms TIME_COLUMN 1 order by time desc
select * from table1 FILL METHOD PREVIOUS TIME_BOUND 2ms TIME_COLUMN 1 order by s9 desc, time desc
select * from (select * from table1 order by time desc) FILL METHOD PREVIOUS TIME_BOUND 2ms order by time
select time,city,device_id,s1,s2 from table2 FILL METHOD PREVIOUS FILL_GROUP 2,3
select time,city,device_id,s1,s2 from table2 FILL METHOD PREVIOUS TIME_COLUMN 1 FILL_GROUP 2,3
select time,city,device_id,s1,s2 from table2 FILL METHOD PREVIOUS TIME_BOUND 2ms FILL_GROUP 2,3
select time,city,device_id,s1,s2 from table2 FILL METHOD PREVIOUS TIME_BOUND 2ms TIME_COLUMN 1 FILL_GROUP 2,3
select time,device_id,s1,s2,s3,s5,s6,s7,s8,s9,s10 from table1 FILL METHOD LINEAR
select time,device_id,s1,s2,s3,s5,s6,s7,s8,s9,s10 from table1 WHERE time > 1 FILL METHOD LINEAR
select time,device_id,s1,s2,s3,s5,s6,s7,s8,s9,s10 from table1 WHERE time > 1 and time < 8 and s2 > 22 FILL METHOD LINEAR
select time,device_id,s1,s2,s3,s5,s6,s7,s8,s9,s10 from table1 FILL METHOD LINEAR TIME_COLUMN 1
select time,device_id,s1,s2,s3,s5,s6,s7,s8,s9,s10 from table1 FILL METHOD LINEAR TIME_COLUMN 10
select time,device_id,s1,s2,s3,s5,s6,s7,s8,s9,s10 from table1 FILL METHOD LINEAR order by time desc
select time,device_id,s1,s2,s3,s5,s6,s7,s8,s9,s10 from table1 FILL METHOD LINEAR TIME_COLUMN 1 order by s9 desc, time desc
select * from (select time,device_id,s1,s2,s3,s5,s6,s7,s8,s9,s10 from table1 order by time desc) FILL METHOD LINEAR order by time
select time,city,device_id,s1,s2 from table3 FILL METHOD LINEAR FILL_GROUP 2,3
select time,city,device_id,s1,s2 from table3 FILL METHOD LINEAR TIME_COLUMN 1 FILL_GROUP 2,3
select * from table1 FILL METHOD CONSTANT 100
select * from table1 FILL METHOD CONSTANT 110.2
select * from table1 FILL METHOD CONSTANT false
select * from table1 FILL METHOD CONSTANT 'iotdb'
select * from table1 FILL METHOD CONSTANT '2018-05-06'
select * from table1 FILL METHOD CONSTANT X'cafebabe99'
select s1 from table1 FILL METHOD PREVIOUS TIME_COLUMN 1
select s1 from table1 FILL METHOD PREVIOUS TIME_BOUND 2ms
select s1 from table1 FILL METHOD PREVIOUS FILL_GROUP 1
select s1, time from table1 FILL METHOD PREVIOUS TIME_BOUND 2ms TIME_COLUMN 1
select s1, time from table1 FILL METHOD PREVIOUS TIME_BOUND 2ms TIME_COLUMN 0
select s1, time from table1 FILL METHOD PREVIOUS TIME_BOUND 2ms TIME_COLUMN 3
select s1, time from table1 FILL METHOD PREVIOUS FILL_GROUP 0
select s1, time from table1 FILL METHOD PREVIOUS FILL_GROUP 3
select s1 from table1 FILL METHOD LINEAR
select s1, time from table1 FILL METHOD LINEAR TIME_COLUMN 1
select s1, time from table1 FILL METHOD LINEAR TIME_COLUMN 0
select s1, time from table1 FILL METHOD LINEAR TIME_COLUMN 3
select s1, time from table1 FILL METHOD LINEAR FILL_GROUP 0
select s1, time from table1 FILL METHOD LINEAR FILL_GROUP 3
