SELECT s1 FROM table3 WHERE device_id = 'd_null' and s1 in (SELECT s1 from table3)
SELECT s1 FROM table3 WHERE device_id = 'd_null' and s1 not in (SELECT s1 from table3)
SELECT device_id, count(*) from table1 group by device_id having count(*) + 25 in (SELECT cast(s1 as INT64) from table3 where device_id = 'd01')
SELECT device_id, count(*) from table1 group by device_id having count(*) + 30 not in (SELECT cast(s1 as INT64) from table3 where device_id = 'd01') and count(*) > 3
SELECT device_id, count(*) from table1 group by device_id having count(*) + 25 in (SELECT cast(s1 as INT64) from table3 where device_id = 'd010')
SELECT device_id, count(*) from table1 group by device_id having count(*) + 25 not in (SELECT cast(s1 as INT64) from table3 where device_id = 'd11') and count(*) > 3
SELECT s1 in (SELECT s1 from table3) from table3 where device_id = 'd_null'
SELECT s1 not in (SELECT s1 from table3) from table3 where device_id = 'd_null'
SELECT s1 not in (SELECT s1 from table3) from table1 where device_id = 'd02'
select s1 from table1 where device_id = 'd01' and s1 not in ((select s1 from table3 where device_id = 'd01'))
select s1 from table1 where device_id = 'd01' and s1 in (select s1 + 30.0 from table3 where device_id = 'd01')
select s1, s2 in (select (s1, s2) from table1) from table1
select (s1, s2) in (select (s1, s2) from table1) from table1
select s1 from table1 where s1 in select s1 from table1
select s1 from table1 where s1 in (select s1 from)
