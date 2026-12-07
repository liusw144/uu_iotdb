CREATE DATABASE test
Use test
CREATE table table1 (device_id STRING TAG, s1 INT32 FIELD, s5 BOOLEAN FIELD, s6 TEXT FIELD)
CREATE table table2 (device_id STRING TAG, s3 FLOAT FIELD, s4 DOUBLE FIELD)
CREATE table table3 (device_id STRING TAG, s2 INT64 FIELD)
INSERT INTO table1(time, device_id, s1) values(100, 'd1', 0)
INSERT INTO table1(time, device_id, s1) values(200, 'd1', 11)
INSERT INTO table1(time, device_id, s1) values(300, 'd1', 22)
INSERT INTO table1(time, device_id, s1) values(400, 'd1', 33)
INSERT INTO table2(time, device_id, s3) values(100, 'd1', 0)
INSERT INTO table2(time, device_id, s3) values(200, 'd1', 11)
INSERT INTO table2(time, device_id, s3) values(300, 'd1', 22)
INSERT INTO table2(time, device_id, s3) values(400, 'd1', 33)
INSERT INTO table2(time, device_id, s4) values(100, 'd1', 44)
INSERT INTO table2(time, device_id, s4) values(200, 'd1', 55)
INSERT INTO table2(time, device_id, s4) values(300, 'd1', 66)
INSERT INTO table2(time, device_id, s4) values(400, 'd1', 77)
use test
select if(s2 > 1, s2, cast(0 as int64)) from table3 limit 4
select case when s1=0 then 99 when s1>22 then 999 else 9999 end from table1
select case when s1=0 then 99 when s1>22 then 999 end from table1
select case s1 when 0 then 99 when 22 then 999 else 9999 end from table1
select case s1 when 0 then 99 when 22 then 999 end from table1
select case when 1=0 then s1/0 when 1!=0 then s1 end from table1
select case when s1+1 then 20 else 22 end from table1
select case s1 when '1' then 20 else 22 end from table1
select case when s1<=0 then true when s1=11 then false else true end from table1
select case when s1<=0 then true else 22 end from table1
select case when s1<=0 then 0 when s1>1 then null end from table1
select case when s1<=0 then 'good' when s1=11 then 'bad' else 'okok' end from table1
select case when s1<=0 then 'good' else 22 end from table1
select case s1 when 0 then true when 11 then false else true end from table1
select case s1 when 0 then true else 22 end from table1
select case s1 when 0 then 'good' when 11 then 'bad' else 'okok' end from table1
select case s1 when 0 then 'good' else 22 end from table1
select case
select case s2
select 2 * case when s1=0 then 99 when s1=22.0 then 999 else 9999 end from table1
select case when s1=0 then 99 when s1=22.0 then 999 else 9999 end +case when s1=11 then 99 else 9999 end from table1
select diff(case when s1=0 then 99 when s1>22 then 999 else 9999 end) from table1
select 2 * case s1 when 0 then 99 when 22 then 999 else 9999 end from table1
select diff(case s1 when 0 then 99 when 22 then 999 else 9999 end) from table1
select case when sin(s1)>=0 then '>0' else '<0' end from table1
select case round(sin(s1)) when 0 then '=0' when -1 then '<0' else '>0' end from table1
select case 0 when sin(s1) then '=0' else '!=0' end from table1
select case when *=* then * else * end from root.sg.d2
select case when s1<=11 then s3 else s4 end from table1, table2 align by device
select case when s3<=11 then s3 else s4 end from table1, root.sg.d2 align by device
select case when s1<=11 then s1 else s1*2 end, case when s3<=11 then s3 else s4 end from table1, table2 align by device
select case s1 when 11 then s3 else s4 end from table1, table2 align by device
select case s3 when 11 then s3 else s4 end from table1, root.sg.d2 align by device
select case s1 when 11 then s1 else s1*2 end, case s3 when 11 then s3 else s4 end from table1, root.sg.d2 align by device
select s1*s1, case when s1<=11 then s3 else s4 end from table1, table2
select case when s2%2==1 then s2 else s2/2 end, case when s1<=11 then s3 else s4 end from table1, table2 limit 5 offset 98
select s1*s1, case s1 when 11 then s3 else s4 end from table1, table2
select case s2%2 when 1 then s2 else s2/2 end, case s3 when 11 then s3 else s4 end from table1, root.sg.d2 limit 5 offset 98
select s4 from table2 where case when s3=0 then s4>44 when s3=22 then s4>0 when time>300 then true end
select case when s3=0 then s4>44 when s3=22 then s4>0 when time>300 then true end from table2
select s4 from table2 where case s3 when 0 then s4>44 when 22 then s4>0 end
select s4 from table2 where case time when 0 then false when 300 then true when 200 then true end
select case when s1=0 OR s1=22 then cast(case when s1=0 then 99 when s1>22 then 999 end as STRING) else 'xxx' end from table1
select case s1 when 0 then cast(case when s1=0 then 99 when s1>22 then 999 end as STRING) when 22 then cast(case when s1=0 then 99 when s1>22 then 999 end as STRING) else 'xxx' end from table1
select case when s3 >= 0 and s3 < 20 and s4 >= 50 and s4 < 60 then 'just so so~~~' when s3 >= 20 and s3 < 40 and s4 >= 70 and s4 < 80 then 'very well~~~' end from table2
SELECT CASE WHEN true THEN 200 + (s1 - 200) END AS result FROM table1
