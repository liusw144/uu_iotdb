CREATE DATABASE test
USE test
CREATE TABLE table1 (device STRING TAG, s1 INT32 FIELD, s2 INT64 FIELD, s3 FLOAT FIELD, s4 DOUBLE FIELD, s5 DATE FIELD, s6 TIMESTAMP FIELD, s7 BOOLEAN FIELD, s8 TEXT FIELD)
insert into table1(device, time, s1, s2, s3, s4, s5, s6, s7, s8) values ('d1', 1, 1, 1, 1.0, 1.0, '2024-01-01', 10, true, 'test')
insert into table1(device, time, s1, s2, s3, s4, s5, s6, s7, s8) values ('d1', 2, 2, 2, 2.0, 2.0, '2024-02-01', 20, true, 'test')
insert into table1(device, time, s1, s2, s3, s4, s5, s6, s7, s8) values ('d1', 3, 3, 3, 3.0, 3.0, '2024-03-01', 30, true, 'test')
CREATE TABLE table2 (device STRING TAG, date DATE FIELD)
insert into table2(device, time, date) values ('d1', 1, '9999-12-31')
insert into table2(device, time, date) values ('d1', 2, '1000-01-01')
USE test
USE test
select s1+s5,s1+s6,s2+s5,s2+s6,s5+s1,s5+s2,s6+s1,s6+s2,s5-s1,s5-s2,s6-s1,s6-s2 from table1
USE test
select -s6 from table1
select -s5 from table1
select -s7 from table1
select -s8 from table1
select s3/0.0,0.0/s3,0.0/0.0,0.0/-s3,-s3/0.0 from table1
select s1/0 from table1
select s2/0 from table1
