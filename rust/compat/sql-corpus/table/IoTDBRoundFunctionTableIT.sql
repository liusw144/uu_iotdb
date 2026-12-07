CREATE DATABASE db
use db
create table table1(device_id STRING TAG, s1 INT32 FIELD, s2 INT64 FIELD, s3 DOUBLE FIELD, s4 FLOAT FIELD, s5 BOOLEAN FIELD, s6 STRING FIELD)
INSERT INTO table1(time,device_id,s1,s2,s3,s4,s5,s6) values(1, 'd1', 2, 3, 0.11234, 101.143445345,true,null)
INSERT INTO table1(time,device_id,s1,s2,s3,s4,s5,s6) values(2, 'd1', 2, 4, 10.11234, 20.1443465345,true,'sss')
INSERT INTO table1(time,device_id,s1,s2,s3,s4,s5,s6) values(3, 'd1', 2, 555, 120.161234, 20.61437245345,true,'sss')
INSERT INTO table1(time,device_id,s1,s2,s3,s4,s5,s6) values(4, 'd1', 2, 12341234, 101.131234, null,true,'sss')
INSERT INTO table1(time,device_id,s1,s2,s3,s4,s5,s6) values(5, 'd1', 2, 55678, 90.116234, 20.8143454345,true,'sss')
INSERT INTO table1(time,device_id,s1,s2,s3,s4,s5,s6) values(6, 'd1', 2, 12355, null, 60.71443345345,true,'sss')
INSERT INTO table1(time,device_id,s1,s2,s3,s4,s5,s6) values(1678695379764, 'd1', 2, 12345, 120.511234, 10.143425345,null,'sss')
flush
select time, round(s1) from table1
select time, round(s2) from table1
select time, round(s3) from table1
select time, round(s4) from table1
select time, round(s1, 1) from table1
select time, round(s2, 1) from table1
select time, round(s3, 1) from table1
select time, round(s3, 2) from table1
select time, round(s3, 3) from table1
select time, round(s3, 4) from table1
select time, round(s4, 5) from table1
select time, round(s4, 1) from table1
select time, round(s1, -1) from table1
select time, round(s2, -1) from table1
select time, round(s3,-1) from table1
select time, round(s4, -1) from table1
select round(s5) from table1
select round(s6) from table1
select round(time) from table1
