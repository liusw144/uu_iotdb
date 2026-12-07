insert into root.sg.d1(time, s1, s2, s3, s4, s5, s6, s7, s8, s10, s11, s12) values (0, 0, 0, 0, 0, true, '0', 0, 0, '2024-01-01', 0, '0')
insert into root.sg.d1(time, s1, s2, s3, s4, s5, s6, s7, s10, s11, s12) values (2, 1, 1, 1, 1, false, '1', 1, '2024-01-02', 1, '1')
insert into root.sg.d1(time, s1, s2, s3, s4, s5, s6, s7, s10, s11, s12) values (4, 2, 2, 2, 2, false, '2', 2, '2024-01-03', 2, '2')
insert into root.sg.d1(time, s1, s2, s3, s4, s5, s6, s8, s10, s11, s12) values (6, 3, 3, 3, 3, true, '3', 3, '2024-01-04', 3, '3')
insert into root.sg.d1(time, s1, s2, s3, s4, s5, s6, s8, s10, s11, s12) values (8, 4, 4, 4, 4, true, '4', 4, '2024-01-05', 4, '4')
insert into root.sg.d1(time, s1, s2, s3, s4, s5, s6, s8, s10, s11, s12) values (10000000000, 5, 5, 5, 5, false, '5', 5, '2024-01-06', 5, '5')
CREATE DATABASE root.sg
CREATE TIMESERIES root.sg.d1.s1 with datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.sg.d1.s2 with datatype=INT64,encoding=PLAIN
CREATE TIMESERIES root.sg.d1.s3 with datatype=FLOAT,encoding=PLAIN
CREATE TIMESERIES root.sg.d1.s4 with datatype=DOUBLE,encoding=PLAIN
CREATE TIMESERIES root.sg.d1.s5 with datatype=BOOLEAN,encoding=PLAIN
CREATE TIMESERIES root.sg.d1.s6 with datatype=TEXT,encoding=PLAIN
CREATE TIMESERIES root.sg.d1.s10 with datatype=DATE,encoding=PLAIN
CREATE TIMESERIES root.sg.d1.s11 with datatype=TIMESTAMP,encoding=PLAIN
CREATE TIMESERIES root.sg.d1.s12 with datatype=STRING,encoding=PLAIN
select STRING_CONTAINS(s6, 's'='0'), STRING_MATCHES(s6, 'regex'='\d') from root.sg.d1
select STRING_CONTAINS(s6, 's'='0'), STRING_MATCHES(s6, 'regex'='\d') from root.sg.d1 align by device
select s7, s8, const(s7, 'value'='1024', 'type'='INT64'), pi(s7, s7), e(s7, s8, s7, s8) from root.sg.d1
select s7, s8, const(s7, 'value'='1024', 'type'='INT64'), pi(s7, s7), e(s7, s8, s7, s8) from root.sg.d1 align by device
select const(s7, 'value'='1024') from root.sg.d1
select const(s8, 'type'='INT64') from root.sg.d1
select const(s8, 'value'='1024', 'type'='long') from root.sg.d1
select const(s8, 'value'='1024e', 'type'='INT64') from root.sg.d1
select cast(s1, 'type'='TEXT'), cast(s3, 'type'='FLOAT'), cast(s5, 'type'='INT32'), cast(s7, 'type'='DOUBLE') from root.sg.d1
select cast(s1, 'type'='TEXT'), cast(s3, 'type'='FLOAT'), cast(s5, 'type'='INT32'), cast(s7, 'type'='DOUBLE') from root.sg.d1 align by device
CREATE TIMESERIES root.sg.d2.s1 with datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.sg.d2.s2 with datatype=INT64,encoding=PLAIN
CREATE TIMESERIES root.sg.d2.s3 with datatype=FLOAT,encoding=PLAIN
CREATE TIMESERIES root.sg.d2.s4 with datatype=DOUBLE,encoding=PLAIN
CREATE TIMESERIES root.sg.d2.s5 with datatype=BOOLEAN,encoding=PLAIN
insert into root.sg.d2(time, s1, s2, s3, s4, s5) values (0, 0, 0, 0, 0, false)
insert into root.sg.d2(time, s1, s2, s3, s4, s5) values (1, 1, 1, 1, 1, true)
insert into root.sg.d2(time, s1, s2, s3, s4, s5) values (2, 1, 1, 1, 1, true)
insert into root.sg.d2(time, s1, s2, s3, s4, s5) values (3, 0, 0, 0, 0, false)
insert into root.sg.d2(time, s1, s2, s3, s4, s5) values (4, 1, 1, 1, 1, true)
insert into root.sg.d2(time, s1, s2, s3, s4, s5) values (5, 0, 0, 0, 0, false)
insert into root.sg.d2(time, s1, s2, s3, s4, s5) values (6, 0, 0, 0, 0, false)
insert into root.sg.d2(time, s1, s2, s3, s4, s5) values (7, 1, 1, 1, 1, true)
insert into root.sg.d2(time, s1, s2, s3, s4, s5) values (10000000000, 0, 0, 0, 0, false)
CREATE TIMESERIES root.sg.d5.s1 with datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.sg.d4.s1 with datatype=FLOAT,encoding=PLAIN
CREATE TIMESERIES root.sg.d4.s2 with datatype=DOUBLE,encoding=PLAIN
CREATE TIMESERIES root.sg.d4.s3 with datatype=INT64,encoding=PLAIN
CREATE TIMESERIES root.sg.d4.s4 with datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.sg.d4.s5 with datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.sg.d4.s6 with datatype=DOUBLE,encoding=PLAIN
CREATE TIMESERIES root.sg.d3.s1 with datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.sg.d6.s1 with datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.sg.d6.s2 with datatype=INT64,encoding=PLAIN
CREATE TIMESERIES root.sg.d6.s3 with datatype=DOUBLE,encoding=PLAIN
CREATE TIMESERIES root.sg.d6.s4 with datatype=FLOAT,encoding=PLAIN
CREATE TIMESERIES root.sg.d6.s5 with datatype=FLOAT,encoding=PLAIN
SET STORAGE GROUP TO root.m4
CREATE TIMESERIES root.m4.d1.s1 with datatype=double,encoding=PLAIN
CREATE TIMESERIES root.m4.d1.s2 with datatype=INT32,encoding=PLAIN
FLUSH
FLUSH
FLUSH
FLUSH
FLUSH
CREATE DATABASE root.testStringFunctions
CREATE TIMESERIES root.testStringFunctions.d1.s1 WITH DATATYPE=TEXT, ENCODING=PLAIN
CREATE TIMESERIES root.testStringFunctions.d1.s2 WITH DATATYPE=TEXT, ENCODING=PLAIN
CREATE TIMESERIES root.testStringFunctions.d1.s3 WITH DATATYPE=STRING, ENCODING=PLAIN
CREATE TIMESERIES root.testStringFunctions.d1.s4 WITH DATATYPE=STRING, ENCODING=PLAIN
INSERT INTO root.testStringFunctions.d1(timestamp,s1,s2) values(1, "1111test1111", " 1111test1111 ")
INSERT INTO root.testStringFunctions.d1(timestamp,s1) values(10000000000, "2222test2222")
INSERT INTO root.testStringFunctions.d1(timestamp,s1,s3) values(1, "1111test1111", " 1111test1111 ")
INSERT INTO root.testStringFunctions.d1(timestamp,s4) values(10000000000, "2222test2222")
select s2, trim(s2) from root.testStringFunctions.d1
select s2, trim(s2) from root.testStringFunctions.d1 align by device
select s4, trim(s4) from root.testStringFunctions.d1
select s4, trim(s4) from root.testStringFunctions.d1 align by device
select s1, s2, strcmp(s1, s2) from root.testStringFunctions.d1
select s1, s2, strcmp(s1, s2) from root.testStringFunctions.d1 align by device
select s3, s4, strcmp(s3, s4) from root.testStringFunctions.d1
select s3, s4, strcmp(s3, s4) from root.testStringFunctions.d1 align by device
select s1, lower(s1) from root.testStringFunctions.d1
select s1, lower(s1) from root.testStringFunctions.d1 align by device
select s3, lower(s3) from root.testStringFunctions.d1
select s3, lower(s3) from root.testStringFunctions.d1 align by device
select s1, upper(s1) from root.testStringFunctions.d1
select s1, upper(s1) from root.testStringFunctions.d1 align by device
select s3, upper(s3) from root.testStringFunctions.d1
select s3, upper(s3) from root.testStringFunctions.d1 align by device
select s1, substring(s1, 3, 7) from root.testStringFunctions.d1
select s1, substring(s1, 3, 7) from root.testStringFunctions.d1 align by device
select s3, substring(s3, 3, 7) from root.testStringFunctions.d1
select s3, substring(s3, 3, 7) from root.testStringFunctions.d1 align by device
select s1, s2, concat(s1, s2, "target1"="IoT", "target2"="DB"), concat(s1, s2, "target1"="IoT", "target2"="DB", "series_behind"="true") from root.testStringFunctions.d1
select s1, s2, concat(s1, s2, "target1"="IoT", "target2"="DB"), concat(s1, s2, "target1"="IoT", "target2"="DB", "series_behind"="true") from root.testStringFunctions.d1 align by device
select s3, s4, concat(s3, s4, "target1"="IoT", "target2"="DB"), concat(s3, s4, "target1"="IoT", "target2"="DB", "series_behind"="true") from root.testStringFunctions.d1
select s3, s4, concat(s3, s4, "target1"="IoT", "target2"="DB"), concat(s3, s4, "target1"="IoT", "target2"="DB", "series_behind"="true") from root.testStringFunctions.d1 align by device
select s1, endsWith(s1, "target"="1111") from root.testStringFunctions.d1
select s1, endsWith(s1, "target"="1111") from root.testStringFunctions.d1 align by device
select s3, endsWith(s3, "target"="1111") from root.testStringFunctions.d1
select s3, endsWith(s3, "target"="1111") from root.testStringFunctions.d1 align by device
select s1, startsWith(s1, "target"="1111") from root.testStringFunctions.d1
select s1, startsWith(s1, "target"="1111") from root.testStringFunctions.d1 align by device
select s3, startsWith(s3, "target"="1111") from root.testStringFunctions.d1
select s3, startsWith(s3, "target"="1111") from root.testStringFunctions.d1 align by device
select s1, locate(s1, "target"="1111"), locate(s1, "target"="1111", "reverse"="true") from root.testStringFunctions.d1
select s1, locate(s1, "target"="1111"), locate(s1, "target"="1111", "reverse"="true") from root.testStringFunctions.d1 align by device
select s3, locate(s3, "target"="1111"), locate(s3, "target"="1111", "reverse"="true") from root.testStringFunctions.d1
select s3, locate(s3, "target"="1111"), locate(s3, "target"="1111", "reverse"="true") from root.testStringFunctions.d1 align by device
select s1, length(s1) from root.testStringFunctions.d1
select s1, length(s1) from root.testStringFunctions.d1 align by device
select s3, length(s3) from root.testStringFunctions.d1
select s3, length(s3) from root.testStringFunctions.d1 align by device
CREATE DATABASE root.testMasterRepair
CREATE TIMESERIES root.testMasterRepair.d1.s1 with datatype=FLOAT,encoding=PLAIN
CREATE TIMESERIES root.testMasterRepair.d1.s2 with datatype=FLOAT,encoding=PLAIN
CREATE TIMESERIES root.testMasterRepair.d1.s3 with datatype=FLOAT,encoding=PLAIN
CREATE TIMESERIES root.testMasterRepair.d1.m1 with datatype=FLOAT,encoding=PLAIN
CREATE TIMESERIES root.testMasterRepair.d1.m2 with datatype=FLOAT,encoding=PLAIN
CREATE TIMESERIES root.testMasterRepair.d1.m3 with datatype=FLOAT,encoding=PLAIN
insert into root.testMasterRepair.d1(time, s1, s2, s3, m1, m2, m3) values (1,1704,1154.55,0.195,1704,1154.55,0.195)
insert into root.testMasterRepair.d1(time, s1, s2, s3, m1, m2, m3) values (2,1702,1152.30,0.193,1702,1152.30,0.193)
insert into root.testMasterRepair.d1(time, s1, s2, s3, m1, m2, m3) values (3,1702,1148.65,0.192,1702,1148.65,0.192)
insert into root.testMasterRepair.d1(time, s1, s2, s3, m1, m2, m3) values (4,1701,1145.20,0.194,1701,1145.20,0.194)
insert into root.testMasterRepair.d1(time, s1, s2, s3, m1, m2, m3) values (7,1703,1150.55,0.195,1703,1150.55,0.195)
insert into root.testMasterRepair.d1(time, s1, s2, s3, m1, m2, m3) values (8,1694,1151.55,0.193,1704,1151.55,0.193)
insert into root.testMasterRepair.d1(time, s1, s2, s3, m1, m2, m3) values (9,1705,1153.55,0.194,1705,1153.55,0.194)
insert into root.testMasterRepair.d1(time, s1, s2, s3, m1, m2, m3) values (10,1706,1152.30,0.190,1706,1152.30,0.190)
select master_repair(s1,s2,s3,m1,m2,m3) from root.testMasterRepair.d1
select master_repair(s1,s2,s3,m1,m2,m3,'output_column'='2') from root.testMasterRepair.d1
select master_repair(s1,s2,s3,m1,m2,m3,'output_column'='3') from root.testMasterRepair.d1
select master_repair(s1,s2,s3,m1,m2,m3,'omega'='2','eta'='3.0','k'='5') from root.testMasterRepair.d1
select master_repair(s1,s2,s3,m1,m2,m3,'omega'='2','eta'='3.0','k'='5','output_column'='2') from root.testMasterRepair.d1
select master_repair(s1,s2,s3,m1,m2,m3,'omega'='2','eta'='3.0','k'='5','output_column'='3') from root.testMasterRepair.d1
CREATE DATABASE root.testChangePoints
CREATE TIMESERIES root.testChangePoints.d1.s1 WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.testChangePoints.d1.s2 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.testChangePoints.d1.s3 WITH DATATYPE=INT64, ENCODING=PLAIN
CREATE TIMESERIES root.testChangePoints.d1.s4 WITH DATATYPE=FLOAT, ENCODING=PLAIN
CREATE TIMESERIES root.testChangePoints.d1.s5 WITH DATATYPE=DOUBLE, ENCODING=PLAIN
CREATE TIMESERIES root.testChangePoints.d1.s6 WITH DATATYPE=TEXT, ENCODING=PLAIN
INSERT INTO root.testChangePoints.d1(timestamp, s1, s2, s3, s4, s5, s6) values(1, true, 1, 1, 1.0, 1.0, "1test1")
INSERT INTO root.testChangePoints.d1(timestamp, s1, s2, s3, s4, s5, s6) values(2, true, 2, 2, 2.0, 1.0, "2test2")
INSERT INTO root.testChangePoints.d1(timestamp, s1, s2, s3, s4, s5, s6) values(3, false, 1, 2, 1.0, 1.0, "2test2")
INSERT INTO root.testChangePoints.d1(timestamp, s1, s2, s3, s4, s5, s6) values(4, true, 1, 3, 1.0, 1.0, "1test1")
INSERT INTO root.testChangePoints.d1(timestamp, s1, s2, s3, s4, s5, s6) values(5, true, 1, 3, 1.0, 1.0, "1test1")
INSERT INTO root.testChangePoints.d1(timestamp, s1, s2, s3, s4, s5, s6) values(10000000000, false, 2, 2, 2.0, 1.0, "2test2")
select change_points(s1), change_points(s2), change_points(s3), change_points(s4), change_points(s5), change_points(s6) from root.testChangePoints.d1
