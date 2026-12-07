CREATE DATABASE root.sg2
create aligned timeseries root.sg2.d1(s1 FLOAT encoding=RLE, s2 INT32 encoding=Gorilla compression=SNAPPY, s3 INT64)
select count(s1) from root.*.* group by level=1
select count(s1) from root.*.* group by level=2
select count(s1) from root.*.* group by level=3
select count(s1) from root.*.* group by level=1,2
select sum(s2) from root.*.* group by level=1
select sum(s2) from root.*.* group by level=2
select sum(s2) from root.*.* group by level=3
select sum(s2) from root.*.* group by level=1,2
select avg(s2) from root.*.* group by level=1
select avg(s2) from root.*.* group by level=2
select avg(s2) from root.*.* group by level=3
select avg(s2) from root.*.* group by level=1,2
select min_time(s3),max_time(s3) from root.*.* group by level=2
select last_value(s3),max_value(s3) from root.*.* group by level=2
select count(s1 + 1) + 1 from root.*.* group by level=1
select count(s1 + 1) + 1 from root.*.* group by level=2
select count(s1 + 1) + 1 from root.*.* group by level=3
select count(s1) + sum(s1) from root.*.* group by level=1
select count(s1) + sum(s1) from root.*.* group by level=2
select count(s1) + sum(s1) from root.*.* group by level=3
select count(s1), COUNT(s1), cOuNt(s1) from root.*.* group by level=1
select Count(s1), COUNT(s1), cOuNt(s1) from root.*.* group by level=1
