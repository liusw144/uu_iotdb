create database db
use db
create table table1(device_id STRING TAG, s1 INT32 FIELD, s2 DOUBLE FIELD)
use db
SELECT time, s1 FROM table1 where device_id='d1'
use db
insert into table1(time,device_id,s2) values (1618283005586000, 'd2',8.76)
select time, s2 from table1 where device_id='d2' and time=53251-05-07T17:06:26.000+08:00
