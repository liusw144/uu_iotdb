CREATE DATABASE testDatabase
Use testDatabase
CREATE table table1 (device_id STRING TAG, s1 INT32 FIELD, s5 BOOLEAN FIELD, s6 TEXT FIELD, s7 INT64 FIELD)
CREATE table table2 (device_id STRING TAG, s3 FLOAT FIELD, s4 DOUBLE FIELD)
CREATE table table3 (device_id STRING TAG, s2 INT64 FIELD)
INSERT INTO table1(time, device_id, s1, s6) values(100, 'd1', 0, 'text100')
INSERT INTO table1(time, device_id, s1, s6) values(200, 'd1', 11, 'text200')
INSERT INTO table1(time, device_id, s1, s6) values(300, 'd1', 22, 'text300')
INSERT INTO table1(time, device_id, s1, s6) values(400, 'd1', 33, 'text400')
INSERT INTO table2(time, device_id, s3) values(100, 'd1', 0)
INSERT INTO table2(time, device_id, s3) values(200, 'd1', 11)
INSERT INTO table2(time, device_id, s3) values(300, 'd1', 22)
INSERT INTO table2(time, device_id, s3) values(400, 'd1', 33)
INSERT INTO table2(time, device_id, s4) values(100, 'd1', 44)
INSERT INTO table2(time, device_id, s4) values(200, 'd1', 55)
INSERT INTO table2(time, device_id, s4) values(300, 'd1', 66)
INSERT INTO table2(time, device_id, s4) values(400, 'd1', 77)
use testDatabase
select if(s1=0, 99, if(s1>22, 999, 9999)) from table1
select if(s1=0, 99, if(s1>22, 999)) from table1
select if(s3=0.0, s4, if(s3=22.0, 999.0, 9999.0)) from table2
select if(s3=0.0, s4, if(s3=22.0, 999.0)) from table2
select if(1=0, s1/0, if(1!=0, s1)) from table1
select if(s1+1, 20, 22) from table1
select if(s1='1', 20, 22) from table1
select if(s1<=0, true, if(s1=11, false, true)) from table1
select if(s1<=0, true, 22) from table1
select if(s1=11, 100, s1) from table1
select if(s1=11, 100, s7) from table1
select if(s1<=0, 'good', if(s1=11, 'bad', 'okk')) from table1
select if(s1<=0, 'good', 22) from table1
select if(s1=11, s1, s7) from table1
select if(s3=11, s3, s4) from table2
select if(s1=0, 99, 1.2) from table1
select 2 * if(s1=0, 99, if(s1=22.0, 999, 9999)) from table1
select if(s1=0, 99, if(s1=22.0, 999, 9999)) + if(s1=11, 99, 9999) from table1
select diff(if(s1=0, 99, if(s1>22, 999, 9999))) from table1
select avg(if(s1=0, 100, s1)) from table1
select max(if(s1=0, 100, s1)) from table1
select avg(if(s1=0, 100, s1)) * max(if(s1=0, 100, s1)) from table1
select if(sin(s1)>=0, '>=0', '<0') from table1
select if(sin(s1)>=0, abs(s1), abs(s1+1)) from table1
select if(max(s1)>=44, max(s1), min(s1)) from table1
select s4 from table2 where if(s3=0, s4>44, if(s3=22, s4>0, if(time>300, true)))
select if(s3=0, s4>44, if(s3=22, s4>0, if(time>300, true))) from table2
select s4 from table2 where if(time=0, false, if(time=300, true, if(time=200, true)))
select if(s1=0 OR s1=22, cast(case when s1=0 then 99 when s1>22 then 999 end as STRING), 'xxx') from table1
select if(s1=0 OR s1=22, cast(if(s1=0, 99, if(s1>22, 999)) as STRING), 'xxx') from table1
select if(s3 >= 0 and s3 < 20 and s4 >= 50 and s4 < 60, 'value1', if(s3 >= 20 and s3 < 40 and s4 >= 70 and s4 < 80, 'value2')) from table2
select if(true, 200 + (s1 - 200)) as result FROM table1
select if(s6 like 'text%', 'true', 'false') FROM table1
select if(s6 is not null, 'true', 'false') FROM table1
select if(s6 in ('text100', 'text200'), 'true', 'false') FROM table1
