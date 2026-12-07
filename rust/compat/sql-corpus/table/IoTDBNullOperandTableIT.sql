CREATE DATABASE test
USE test
CREATE TABLE sg1(device STRING TAG, s1 INT32 FIELD, s2 INT32 FIELD, s3 BOOLEAN FIELD, s4 BOOLEAN FIELD, s5 TEXT FIELD)
INSERT INTO sg1(time,device,s1,s3,s4) values(1, 'd1', 1, true, false)
INSERT INTO sg1(time,device,s1,s3) values(2, 'd1', 2, true)
INSERT INTO sg1(time,device,s1,s4) values(3, 'd1', 3, false)
flush
select s1=s2, s1>s2, s1<s2, s5 like 'test' , s2 in (1,2), s2 between 1 and 3 from sg1
select s1,s2 is null, s2 is not null, s5 is null, s5 is not null from sg1
select s3 or s3, s4 and s4, s3 or s4, s3 and s4 from sg1
select s1, s3, s4 from sg1 where s2>0
select s1, s3, s4 from sg1 where s2 is not null
select s1, s3, s4 from sg1 where s2 is null and s5 is null
select s1, s3, s4 from sg1 where s2 is null and s5 is null order by device
