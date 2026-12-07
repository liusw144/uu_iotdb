select Time,s2, s3 from table0 where device='d1' and s2 - 1 >= 9 and s2 < 30
select Time,s2, s3 from table0 where device='d1' and 9 <= s2 - 1 and 30 > s2
select Time,s2, s3 from table0 where device='d1' and 9 <= s2 - 1 and 30 > s2 and 19 < time
select Time,s3 from table0 where device='d1' and s2 - 1 >= 9 and s2 < 30
select Time,s2 from table0 where device='d1' and s2 - 1 >= 9 and s2 < 30
select Time,s2 from table0 where device='d1' and s2 - 1 >= 9 and s2 < 30 offset 3 limit 2
select Time,s2, s3 + 1 from table0 where device='d1' and s3 + 1 > 16
select Time,s2 from table0 where device='d1' and s3 + 1 > 16
select Time,s3 from table0 where device='d1' and s3 + 1 > 16
select Time,s3 from table0 where device='d1' and s3 + 1 > 16 limit 3
select Time,s2, s3 from table0 where device='d2' and s2 - 1 >= 9 and s2 < 30
select Time,s3 from table0 where device='d2' and s2 - 1 >= 9 and s2 < 30
select Time,s2 from table0 where device='d2' and s2 - 1 >= 9 and s2 < 30
select Time,s2 from table0 where device='d2' and s2 - 1 >= 9 and s2 < 30 offset 2 limit 3
select Time,s2, s3 from table0 where device='d2' and s3 + 1 > 16
select Time,s2 from table0 where device='d2' and s3 + 1 > 16
select Time,s3 from table0 where device='d2' and s3 + 1 > 16
select Time,s3 from table0 where device='d2' and s3 + 1 > 16 offset 10
select count(s2), count(s3) from d1 where s2 - 1 >= 9 and s2 < 30
select count(s3) from d1 where s2 - 1 >= 9 and s2 < 30
select count(s2) from d1 where s2 - 1 >= 9 and s2 < 30
select Time, Device,s2, s3 from table0 where s2 - 1 >= 9 and s2 < 30 order by device desc
select Time,Device,s2, s3 + 1 from table0 where s3 + 1 > 16 order by device
select count(s2), sum(s3) from d1, d2 where s2 - 1 >= 9 and s2 < 30 order by device desc align by device
select count(s2), sum(s3 + 1) from d1, d2 where s3 + 1 > 16 align by device
