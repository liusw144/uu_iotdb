create database root.last_query_filter
create aligned timeseries root.last_query_filter.d1(s1 INT32 encoding=RLE, s2 INT32 encoding=RLE, s3 INT32 encoding=RLE)
insert into root.last_query_filter.d1(time,s1,s2) aligned values(1,1,11)
insert into root.last_query_filter.d1(time,s1,s2) aligned values(2,2,22)
insert into root.last_query_filter.d1(time,s3) aligned values(100,100)
insert into root.last_query_filter.d1(time,s3) aligned values(101,101)
flush
select last s1,s2 from root.last_query_filter.d1 where time >= 100 and time <= 101
