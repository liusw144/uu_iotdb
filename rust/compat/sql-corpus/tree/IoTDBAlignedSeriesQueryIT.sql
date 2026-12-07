select * from root.sg1.d1
select * from root.sg1.*
select * from root.sg1.d1 where time >= 9 and time <= 33
select s1,s4,s5 from root.sg1.d1
select s1,s4 from root.sg1.d1
select s1,s4,s5 from root.sg1.d1 where time >= 16 and time <= 34
select d2.s5, d1.s4, d2.s1, d1.s5, d2.s4, d1.s1 from root.sg1 where time >= 16 and time <= 34
select * from root.sg1.d1 where s4 = true
select * from root.sg1.d1 where s1 > 11 and s2 <= 33
select * from root.sg1.d1 where s1 >= 13 or s2 < 33
select * from root.sg1.* where root.sg1.d1.s2 > 16 and root.sg1.d2.s3 <= 36
select * from root.sg1.* where root.sg1.d1.s2 > 16 or root.sg1.d2.s4 = false
select * from root.sg1.d1 where time >= 9 and time <= 33 and s1 < 19
select * from root.sg1.d1 where time >= 9 and time <= 33 or s5 = 'aligned_test36' or s5 = 'aligned_test37'
select * from root.sg1.d1 where time >= 9 and time <= 33 offset 5 limit 5
select s1,s4,s5 from root.sg1.d1 where s1 < 17 or s5 = 'aligned_test34'
select s1,s4 from root.sg1.d1 where s1 < 19 and s4 = false
select s1,s4,s5 from root.sg1.d1 where time >= 16 and time <= 34 and s4=false
select d2.s5, d1.s4, d2.s1, d1.s5, d2.s4, d1.s1 from root.sg1 where time >= 16 and time <= 34 and (d1.s1 >= 18 or d2.s4 = true)
select count(*) from root.sg1.d1
select count(*) from root.sg1.*
select count(*) from root.sg1.d1 where time >= 9 and time <= 33
select count(s1),count(s2),count(s3),sum(s1),sum(s2),sum(s3),avg(s1),avg(s2),avg(s3) from root.sg1.d1
select count(s1),count (s2),count (s3),sum(s1),sum(s2),sum(s3),avg(s1),avg(s2),avg(s3) from root.sg1.d1 where time>=16 and time<=34
select count(s2) from root.sg1.d1 where time>=16 and time<=34
select sum(s3) from root.sg1.d1 where time>=16 and time<=34
select avg(s2) from root.sg1.d1 where time>=16 and time<=34
select count(s4) from root.sg1.d1 where s4 = true
select count(s1), sum(s1), avg(s1), first_value(s1), last_value(s1), min_time(s1), max_time(s1),max_value(s1), min_value(s1) from root.sg1.d1 where s1 < 10
select count(*) from root.sg1.d1 where s4 = true
select sum(s1), count(s4), min_value(s3), max_time(s2) from root.sg1.d1 where s4 = true
select * from root.sg1.d1 align by device
select * from root.sg1.* align by device
select * from root.sg1.d1 where time >= 9 and time <= 33 align by device
select s1,s4,s5 from root.sg1.d1 align by device
select s1,s4 from root.sg1.d1 align by device
select s1,s4,s5 from root.sg1.d1 where time >= 16 and time <= 34 align by device
select * from root.sg1.d1 where s4 = true align by device
select * from root.sg1.d1 where s1 > 11 and s2 <= 33 align by device
select * from root.sg1.d1 where time >= 9 and time <= 33 and s1 < 19 align by device
select s1,s4,s5 from root.sg1.d1 where s1 < 17 or s5 = 'aligned_test34' align by device
select s1,s4 from root.sg1.d1 where s1 < 19 and s4 = false align by device
select count(*) from root.sg1.d1 align by device
select count(*) from root.sg1.* align by device
select count(*) from root.sg1.d1 where time >= 9 and time <= 33 align by device
select count(s1),count(s2),count(s3),sum(s1),sum(s2),sum(s3),avg(s1),avg(s2),avg(s3) from root.sg1.d1 align by device
select count(s4) from root.sg1.d1 where s4 = true align by device
select count(s1), sum(s1), avg(s1), first_value(s1), last_value(s1), min_time(s1), max_time(s1),max_value(s1), min_value(s1) from root.sg1.d1 where s1 < 10 align by device
select count(*) from root.sg1.d1 where s4 = true align by device
select sum(s1), count(s4), min_value(s3), max_time(s2) from root.sg1.d1 where s4 = true align by device
