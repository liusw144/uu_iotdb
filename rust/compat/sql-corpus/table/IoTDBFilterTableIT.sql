CREATE DATABASE test
USE test
CREATE TABLE testNaN(device STRING TAG, n1 DOUBLE FIELD, n2 DOUBLE FIELD)
CREATE TABLE testTimeSeries(device STRING TAG, s1 BOOLEAN FIELD, s2 BOOLEAN FIELD)
CREATE TABLE testUDTF(device STRING TAG, s1 TEXT FIELD, s2 DOUBLE FIELD)
CREATE TABLE sg1(device STRING TAG, s1 DOUBLE FIELD, s2 TEXT FIELD)
USE test
insert into sg1(time, device, s1, s2) values (1,'d1',1,'1')
insert into sg1(time, device, s1, s2) values (2,'d1',2,'2')
insert into testUDTF(time, device, s1, s2) values (1,'d1','ss',0)
insert into testUDTF(time, device, s1, s2) values (2,'d1','d',3)
select s1, s2 from testTimeSeries Where s2
select s1, s2 from testTimeSeries Where s1 and s2
select s1, s2 from testTimeSeries Where s1 or s2
select s1, s2 from testTimeSeries Where s1 or false
select n1 from testNaN where n1/n2 > 0
USE test
USE test
select s2 from sg1 where s1 = 1 and s2 >= '1' and s2 <= '2'
select s1 from sg1 where s1
select s1 from testUDTF where STRING_CONTAINS(s1, 's'='s')
select s1 from testUDTF where sin(s2) = 0
select s1 from testUDTF where sin(s2)
select s1 from sg1 where s1 != null
select s1 from sg1 where s1 <> null
select s1 from sg1 where s1 = null
select s1 + null from sg1
select s1 - null from sg1
