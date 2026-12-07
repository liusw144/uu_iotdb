CREATE DATABASE test
USE test
CREATE TABLE table1(device_id STRING TAG, s1 INT32 FIELD, s2 INT64 FIELD, s3 FLOAT FIELD, s4 DOUBLE FIELD, s5 BOOLEAN FIELD, s6 TEXT FIELD, s7 STRING FIELD, s8 BLOB FIELD, s9 TIMESTAMP FIELD, s10 DATE FIELD)
INSERT INTO table1(time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 1, 11, 1.1, 11.1, true, 'text1', 'string1', X'cafebabe01', 1, '2024-10-01')
INSERT INTO table1(time,device_id,s1,s2,s3,s4,s5) values(2, 'd1', 2, 22, 2.2, 22.2, false)
INSERT INTO table1(time,device_id,s6,s7,s8,s9,s10) values(3, 'd1', 'text3', 'string3', X'cafebabe03', 3, '2024-10-03')
INSERT INTO table1(time,device_id,s6,s7,s8,s9,s10) values(4, 'd1', 'text4', 'string4', X'cafebabe04', 4, '2024-10-04')
INSERT INTO table1(time,device_id,s1,s2,s3,s4,s5) values(5, 'd1', 5, 55, 5.5, 55.5, false)
flush
INSERT INTO table1(time,device_id,s1,s2,s3,s4,s5) values(7, 'd1', 7, 77, 7.7, 77.7, true)
INSERT INTO table1(time,device_id,s6,s7,s8,s9,s10) values(8, 'd1', 'text8', 'string8', X'cafebabe08', 8, '2024-10-08')
CREATE TABLE table2(city STRING TAG, device_id STRING TAG, s1 INT32 FIELD, s2 INT64 FIELD)
INSERT INTO table2(time,city,device_id,s2) values(1, 'shanghai', 'd1', 02111)
INSERT INTO table2(time,city,device_id,s1) values(2, 'shanghai', 'd1', 0212)
INSERT INTO table2(time,city,device_id,s2) values(1, 'beijing', 'd1', 01011)
INSERT INTO table2(time,city,device_id,s1) values(2, 'beijing', 'd1', 0102)
INSERT INTO table2(time,city,device_id,s1) values(3, 'beijing', 'd1', 0103)
INSERT INTO table2(time,city,device_id,s1) values(4, 'beijing', 'd1', 0104)
INSERT INTO table2(time,city,device_id,s1) values(1, 'beijing', 'd2', 0101)
INSERT INTO table2(time,city,device_id,s2) values(2, 'beijing', 'd2', 01022)
INSERT INTO table2(time,city,device_id,s2) values(3, 'beijing', 'd2', 01033)
INSERT INTO table2(time,city,device_id,s2) values(4, 'beijing', 'd2', 01044)
CREATE TABLE table3(city STRING TAG, device_id STRING TAG, s1 INT32 FIELD, s2 INT64 FIELD)
INSERT INTO table3(time,city,device_id,s2) values(1, 'shanghai', 'd1', 02111)
INSERT INTO table3(time,city,device_id,s1) values(2, 'shanghai', 'd1', 0212)
INSERT INTO table3(time,city,device_id,s2) values(1, 'beijing', 'd1', 01011)
INSERT INTO table3(time,city,device_id,s1) values(2, 'beijing', 'd1', 0102)
INSERT INTO table3(time,city,device_id,s1,s2) values(3, 'beijing', 'd1', 0103,01033)
INSERT INTO table3(time,city,device_id,s1) values(4, 'beijing', 'd1', 0104)
INSERT INTO table3(time,city,device_id,s1) values(1, 'beijing', 'd2', 0101)
INSERT INTO table3(time,city,device_id,s2) values(2, 'beijing', 'd2', 01022)
INSERT INTO table3(time,city,device_id,s1,s2) values(3, 'beijing', 'd2', 0103, 01033)
INSERT INTO table3(time,city,device_id,s2) values(4, 'beijing', 'd2', 01044)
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
USE test
SET SQL_DIALECT = TABLE
select * from table1 FILL METHOD CONSTANT X'cafebabe99'
select * from table1 FILL METHOD NEXT
select * from table1 FILL METHOD NEXT TIME_BOUND 2ms TIME_COLUMN 1
select * from table1 FILL METHOD NEXT TIME_BOUND 2ms TIME_COLUMN 11
select s1,s6 from table1 FILL METHOD NEXT
select time,s1,s6 from table1 FILL METHOD NEXT order by time desc
select * from (select time,s1,s6 from table1 order by time desc) FILL METHOD NEXT order by time
select time,s1 from table1 FILL METHOD NEXT limit 3
select time,city,device_id,s1,s2 from table2 FILL METHOD NEXT FILL_GROUP 2,3
select time,city,device_id,s1,s2 from table2 FILL METHOD NEXT TIME_COLUMN 1 FILL_GROUP 2,3
select time,city,device_id,s1,s2 from table2 FILL METHOD NEXT TIME_BOUND 2ms TIME_COLUMN 1 FILL_GROUP 2,3
select s1 from table1 FILL METHOD PREVIOUS TIME_COLUMN 1
select s1 from table1 FILL METHOD PREVIOUS TIME_BOUND 2ms
select s1 from table1 FILL METHOD PREVIOUS FILL_GROUP 1
select s1, time from table1 FILL METHOD PREVIOUS TIME_BOUND 2ms TIME_COLUMN 1
select s1, time from table1 FILL METHOD PREVIOUS TIME_BOUND 2ms TIME_COLUMN 0
select s1, time from table1 FILL METHOD PREVIOUS TIME_BOUND 2ms TIME_COLUMN 3
select s1, time from table1 FILL METHOD PREVIOUS FILL_GROUP 0
select s1, time from table1 FILL METHOD PREVIOUS FILL_GROUP 3
select s1 from table1 FILL METHOD NEXT TIME_COLUMN 1
select s1 from table1 FILL METHOD NEXT TIME_BOUND 2ms
select s1 from table1 FILL METHOD NEXT FILL_GROUP 1
select s1 from table1 FILL METHOD LINEAR
select s1, time from table1 FILL METHOD LINEAR TIME_COLUMN 1
select s1, time from table1 FILL METHOD LINEAR TIME_COLUMN 0
select s1, time from table1 FILL METHOD LINEAR TIME_COLUMN 3
select s1, time from table1 FILL METHOD LINEAR FILL_GROUP 0
select s1, time from table1 FILL METHOD LINEAR FILL_GROUP 3
