CREATE DATABASE root.sg
CREATE TIMESERIES root.sg.d1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.sg.d1.s2 WITH DATATYPE=INT64, ENCODING=PLAIN
CREATE TIMESERIES root.sg.d2.s3 WITH DATATYPE=FLOAT, ENCODING=PLAIN
CREATE TIMESERIES root.sg.d2.s4 WITH DATATYPE=DOUBLE, ENCODING=PLAIN
CREATE TIMESERIES root.sg.d1.s5 WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.sg.d1.s6 WITH DATATYPE=TEXT, ENCODING=PLAIN
INSERT INTO root.sg.d1(timestamp,s1) values(0, 0)
INSERT INTO root.sg.d1(timestamp,s1) values(1000000, 11)
INSERT INTO root.sg.d1(timestamp,s1) values(20000000, 22)
INSERT INTO root.sg.d1(timestamp,s1) values(210000000, 33)
INSERT INTO root.sg.d2(timestamp,s3) values(0, 0)
INSERT INTO root.sg.d2(timestamp,s3) values(1000000, 11)
INSERT INTO root.sg.d2(timestamp,s3) values(20000000, 22)
INSERT INTO root.sg.d2(timestamp,s3) values(210000000, 33)
INSERT INTO root.sg.d2(timestamp,s4) values(0, 44)
INSERT INTO root.sg.d2(timestamp,s4) values(1000000, 55)
INSERT INTO root.sg.d2(timestamp,s4) values(20000000, 66)
INSERT INTO root.sg.d2(timestamp,s4) values(210000000, 77)
select case when s1=0 then 99 when s1>22 then 999 else 9999 end from root.sg.d1
select case when s1=0 then 99 when s1>22 then 999 end from root.sg.d1
select case s1 when 0 then 99 when 22 then 999 else 9999 end from root.sg.d1
select case s1 when 0 then 99 when 22 then 999 end from root.sg.d1
select case when 1=0 then s1/0 when 1!=0 then s1 end from root.sg.d1
select case when s1+1 then 20 else 22 end from root.sg.d1
select case s1 when "1" then 20 else 22 end from root.sg.d1
select case when s1<=0 then true when s1=11 then false else true end from root.sg.d1
select case when s1<=0 then true else 22 end from root.sg.d1
select case when s1<=0 then "good" when s1=11 then "bad" else "okok" end from root.sg.d1
select case when s1<=0 then "good" else 22 end from root.sg.d1
select case when s1=0 then 99 when s1=11 then 99.9 when s1=22 then 8589934588 when s1=33 then 999.9999999999 else 10086 end as `result` from root.sg.d1
select case s1 when 0 then true when 11 then false else true end from root.sg.d1
select case s1 when 0 then true else 22 end from root.sg.d1
select case s1 when 0 then "good" when 11 then "bad" else "okok" end from root.sg.d1
select case s1 when 0 then "good" else 22 end from root.sg.d1
select case s1 when 0 then 99 when 11 then 99.9 when 22 then 8589934588 when 33 then 999.9999999999 else 10086 end as `result` from root.sg.d1
select case
select case s2
select 2 * case when s1=0 then 99 when s1=22.0 then 999 else 9999 end from root.sg.d1
select case when s1=0 then 99 when s1=22.0 then 999 else 9999 end +case when s1=11 then 99 else 9999 end from root.sg.d1, root.sg.d2
select diff(case when s1=0 then 99 when s1>22 then 999 else 9999 end) as `result` from root.sg.d1
select avg(case when s1=0 then 99 when s1>22 then 999 else 9999 end) as `result` from root.sg.d1
select max_value(case when s1=0 then 99 when s1>22 then 999 else 9999 end) as `result` from root.sg.d1
select avg(case when s1=0 then 99 when s1>22 then 999 else 9999 end) * max_value(case when s1=0 then 99 when s1>22 then 999 else 9999 end) from root.sg.d1
select change_points(case when s1=0 then 99 end) from root.sg.d1
select change_points(s1) + case when s1=0 then 99 end from root.sg.d1
select 2 * case s1 when 0 then 99 when 22.0 then 999 else 9999 end from root.sg.d1
select case s1 when 0 then 99 when 22.0 then 999 else 9999 end +case s3 when 11 then 99 else 9999 end from root.sg.d1, root.sg.d2
select diff(case s1 when 0 then 99 when 22 then 999 else 9999 end) as `result` from root.sg.d1
select avg(case s1 when 0 then 99 when 22 then 999 else 9999 end) as `result` from root.sg.d1
select max_value(case s1 when 0 then 99 when 22 then 999 else 9999 end) as `result` from root.sg.d1
select avg(case s1 when 0 then 99 when 22 then 999 else 9999 end) * max_value(case s1 when 0 then 99 when 22 then 999 else 9999 end) from root.sg.d1
select change_points(case s1 when 0 then 99 end) from root.sg.d1
select change_points(s1) + case when s1=0 then 99 end from root.sg.d1
select case when sin(s1)>=0 then ">0" else "<0" end from root.sg.d1
select case when s1<=11 then CAST(diff(s1) as TEXT) else CAST(s1-1 as TEXT) end from root.sg.d1 align by device
select case when s1=0 then change_points(s1) end from root.sg.d1
select case round(sin(s1)) when 0 then "=0" when -1 then "<0" else ">0" end from root.sg.d1
select case 0 when sin(s1) then "=0" else "!=0" end from root.sg.d1
select case s1 when 11 then CAST(diff(s1) as TEXT) else CAST(s1-1 as TEXT) end from root.sg.d1 align by device
select case s1 when 0 then change_points(s1) end from root.sg.d1
select case when *=* then * else * end from root.sg.d2
select case * when * then * else * end from root.sg.d2
select case when s1<=11 then s3 else s4 end from root.sg.d1, root.sg.d2 align by device
select case when s3<=11 then s3 else s4 end from root.sg.d1, root.sg.d2 align by device
select case when s1<=11 then s1 else s1*2 end, case when s3<=11 then s3 else s4 end from root.sg.d1, root.sg.d2 align by device
select case s1 when 11 then s3 else s4 end from root.sg.d1, root.sg.d2 align by device
select case s3 when 11 then s3 else s4 end from root.sg.d1, root.sg.d2 align by device
select case s1 when 11 then s1 else s1*2 end, case s3 when 11 then s3 else s4 end from root.sg.d1, root.sg.d2 align by device
select s1*s1, case when s1<=11 then s3 else s4 end from root.sg.d1, root.sg.d2
select case when s2%2==1 then s2 else s2/2 end, case when s1<=11 then s3 else s4 end from root.sg.d1, root.sg.d2 limit 5 offset 98
select s1*s1, case s1 when 11 then s3 else s4 end from root.sg.d1, root.sg.d2
select case s2%2 when 1 then s2 else s2/2 end, case s3 when 11 then s3 else s4 end from root.sg.d1, root.sg.d2 limit 5 offset 98
select s4 from root.sg.d2 where case when s3=0 then s4>44 when s3=22 then s4>0 when time>200000000 then true end
select case when s3=0 then s4>44 when s3=22 then s4>0 when time>200000000 then true end as result from root.sg.d2
select s4 from root.sg.d2 where case s3 when 0 then s4>44 when 22 then s4>0 end
select case s3 when 0 then s4>44 when 22 then s4>0 end as result from root.sg.d2
select s4 from root.sg.d2 where case time when 0 then false when 20000000 then true when 1000000 then true end
select case when s1=0 || s1=22 then cast(case when s1=0 then 99 when s1>22 then 999 end as TEXT) else "xxx" end from root.sg.d1
select case s1 when 0 then cast(case when s1=0 then 99 when s1>22 then 999 end as TEXT) when 22 then cast(case when s1=0 then 99 when s1>22 then 999 end as TEXT) else "xxx" end from root.sg.d1
select case when s3 >= 0 and s3 < 20 and s4 >= 50 and s4 < 60 then 'just so so~~~' when s3 >= 20 and s3 < 40 and s4 >= 70 and s4 < 80 then 'very well~~~' end as result from root.sg.d2
select case when s3 < 20 or s4 > 60 then "just so so~~~" when s3 > 20 or s4 < 60 then "very well~~~" end from root.sg.d2
SELECT CASE WHEN true THEN 200 + (s1 - 200) END AS result FROM root.sg.d1
