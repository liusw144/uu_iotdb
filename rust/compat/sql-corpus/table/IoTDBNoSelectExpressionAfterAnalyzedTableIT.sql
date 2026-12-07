CREATE DATABASE test
USE test
CREATE TABLE sg(device STRING TAG, s1 INT32 FIELD)
insert into sg(time,device,s1) values(1,'d1',1)
insert into sg(time,device,s1,s2) values(1,'d1',1,1)
select s2 from sg where s1>0 order by device
select s1, s2 from sg where s1>0 order by device
select s2 from sg where s1>0
