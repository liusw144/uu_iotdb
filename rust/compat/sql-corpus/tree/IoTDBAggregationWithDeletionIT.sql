delete timeseries root.sg1.d1.s2
delete from root.sg1.d1.s1 where time <= 21
select count(*) from root.sg1.d1
select count(*) from root.sg1.*
select count(*) from root.sg1.d1 where time >= 9 and time <= 33
select count(s1),count (s3),sum(s1),sum(s3),avg(s1),avg(s3) from root.sg1.d1
select count(s1),count (s3),sum(s1),sum(s3),avg(s1),avg(s3) from root.sg1.d1 where time>=16 and time<=34
select count(s1) from root.sg1.d1 where time>=16 and time<=20
select sum(s1) from root.sg1.d1 where time>=16 and time<=20
select avg(s1) from root.sg1.d1 where time>=16 and time<=20
select count(s4) from root.sg1.d1 where s4 = true
select count(*) from root.sg1.d1 where s4 = true
select count(s1), max_time(s4), min_value(s3) from root.sg1.d1 where s4 = true
