select Time,s1,s2,s3,s4,s5 from table0 where device='d1' order by time
select Time,s1,s2,s3,s4,s5 from table0 where device='d1' and time >= 9 and time <= 33 order by time
select Time,s1,s4,s5 from table0 where device='d1'
select Time,s1,s4 from table0 where device='d1'
select Time,s1,s4,s5 from table0 where device='d1' and time >= 16 and time <= 34
select Time,s1,s2,s3,s4,s5 from table0 where device='d1' and s4 = true
select Time,s1,s2,s3,s4,s5 from table0 where device='d1' and s1 > 11.0 and s2 <= 33 order by time asc
select Time,s1,s2,s3,s4,s5 from table0 where device='d1' and (s1 >= 13.0 or s2 < 33) order by time asc
select Time,s1,s2,s3,s4,s5 from table0 where device='d1' and time >= 9 and time <= 33 and s1 < 19.0
select Time,s1,s2,s3,s4,s5 from table0 where device='d1' and time >= 9 and time <= 33 offset 5 limit 5
select Time,s1,s4,s5 from table0 where device='d1' and s1 < 17.0 or s5 = 'aligned_test34'
select Time,s1,s4 from table0 where device='d1' and s1 < 19.0 and s4 = false
select Time,s1,s4,s5 from table0 where device='d1' and time >= 16 and time <= 34 and s4=false
select count(*) from d1
select count(*) from root.sg1.*
select count(*) from d1 where time >= 9 and time <= 33
select count(s1),count(s2),count(s3),sum(s1),sum(s2),sum(s3),avg(s1),avg(s2),avg(s3) from d1
select count(s1),count (s2),count (s3),sum(s1),sum(s2),sum(s3),avg(s1),avg(s2),avg(s3) from d1 where time>=16 and time<=34
select count(s2) from d1 where time>=16 and time<=34
select sum(s3) from d1 where time>=16 and time<=34
select avg(s2) from d1 where time>=16 and time<=34
select count(s4) from d1 where s4 = true
select count(s1), sum(s1), avg(s1), first_value(s1), last_value(s1), min_time(s1), max_time(s1),max_value(s1), min_value(s1) from d1 where s1 < 10
select count(*) from d1 where s4 = true
select sum(s1), count(s4), min_value(s3), max_time(s2) from d1 where s4 = true
select Time,device,s1,s2,s3,s4,s5 from table0 where device='d1' order by time
select Time,device,s1,s2,s3,s4,s5 from table0 order by device, time
select Time,device,s1,s2,s3,s4,s5 from table0 where device='d1' and time >= 9 and time <= 33 order by time
select Time,device,s1,s4,s5 from table0 where device='d1'
select Time,Device,s1,s4 from table0 where device='d1'
select Time,Device,s1,s4,s5 from table0 where device='d1' and time >= 16 and time <= 34 order by time
select Time,Device,s1,s2,s3,s4,s5 from table0 where device='d1' and s4 = true order by time
select Time,Device,s1,s2,s3,s4,s5 from table0 where device='d1' and s1 > 11.0 and s2 <= 33 order by time
select Time,Device,s1,s2,s3,s4,s5 from table0 where device='d1' and time >= 9 and time <= 33 and s1 < 19.0 order by time
select Time,Device,s1,s4,s5 from table0 where device='d1' and s1 < 17.0 or s5 = 'aligned_test34' order by time
select Time,Device,s1,s4 from table0 where device='d1' and s1 < 19.0 and s4 = false order by time
select count(*) from d1 align by device
select count(*) from root.sg1.* align by device
select count(*) from d1 where time >= 9 and time <= 33 align by device
select count(s1),count(s2),count(s3),sum(s1),sum(s2),sum(s3),avg(s1),avg(s2),avg(s3) from d1 align by device
select count(s4) from d1 where s4 = true align by device
select count(s1), sum(s1), avg(s1), first_value(s1), last_value(s1), min_time(s1), max_time(s1),max_value(s1), min_value(s1) from d1 where s1 < 10 align by device
select count(*) from d1 where s4 = true align by device
select sum(s1), count(s4), min_value(s3), max_time(s2) from d1 where s4 = true align by device
