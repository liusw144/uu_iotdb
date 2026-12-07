create database test
use test
create table table1(device string tag, value int32 field)
insert into table1(time,device,value) values(2020-01-01 00:00:01.000,'d1',1)
insert into table1(time,device,value) values(2020-01-01 00:00:03.000,'d1',3)
insert into table1(time,device,value) values(2020-01-01 00:00:05.000,'d1',5)
insert into table1(time,device,value) values(2020-01-01 00:00:08.000,'d2',8)
create table table2(device string tag, value int32 field)
insert into table2(time,device,value) values(2020-01-01 00:00:02.000,'d1',20)
insert into table2(time,device,value) values(2020-01-01 00:00:03.000,'d1',30)
insert into table2(time,device,value) values(2020-01-01 00:00:04.000,'d2',40)
insert into table2(time,device,value) values(2020-01-01 00:00:05.000,'d2',50)
SELECT t1.time as time1, t1.device as device1, t1.value as value1, t2.time as time2, t2.device as device2, t2.value as value2 FROM table1 t1 ASOF INNER JOIN table2 t2 ON t1.time>=t2.time order by time1
SELECT t1.time as time1, t1.device as device1, t1.value as value1, t2.time as time2, t2.device as device2, t2.value as value2 FROM table1 t1 ASOF(tolerance 2s) INNER JOIN table2 t2 ON t1.time>=t2.time order by time1
SELECT t1.time as time1, t1.device as device1, t1.value as value1, t2.time as time2, t2.device as device2, t2.value as value2 FROM table1 t1 ASOF(tolerance 2s) INNER JOIN table2 t2 ON t1.device=t2.device AND t1.time>=t2.time order by time1
SELECT t1.time as time1, t1.device as device1, t1.value as value1, t2.time as time2, t2.device as device2, t2.value as value2 FROM table1 t1 ASOF LEFT JOIN table2 t2 ON t1.time>=t2.time order by time1
SELECT t1.time as time1, t1.device as device1, t1.value as value1, t2.time as time2, t2.device as device2, t2.value as value2 FROM table1 t1 ASOF LEFT JOIN table2 t2 ON t1.device=t2.device AND t1.time>=t2.time order by time1
SELECT t1.time as time1, t1.device as device1, t1.value as value1, t2.time as time2, t2.device as device2, t2.value as value2 FROM table1 t1 ASOF LEFT JOIN table2 t2 ON t1.time<t2.time order by time1
SELECT t1.time as time1, t1.device as device1, t1.value as value1, t2.time as time2, t2.device as device2, t2.value as value2 FROM table1 t1 ASOF LEFT JOIN table2 t2 ON t1.device=t2.device AND t1.time<t2.time order by time1
