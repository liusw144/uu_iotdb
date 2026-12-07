select s1 from table1 where s1 = (select s1 from table1)
select s1 from table1 where time = (select time from table4)
select s1 from table1 where s1 = (select s1 from)
select s1 from table1 where s1 = select s1 from table1
select s1 from table1 where s1 = (select max(s1) from table1) and
SELECT device_id, count(*) from table1 group by device_id having count(*) > 3 + (SELECT count(*) from table2 where device_id = 'd01')
