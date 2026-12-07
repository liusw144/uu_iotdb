CREATE DATABASE test
USE test
CREATE TABLE sg1(device STRING TAG, s1 INT32 FIELD, s2 DOUBLE FIELD, s3 STRING FIELD, s4 DATE FIELD, s5 TIMESTAMP FIELD)
insert into sg1(time,device,s1,s2,s3,s4,s5) values(0,'d1',0,0,'0','2024-01-01',0)
insert into sg1(time,device,s1,s2,s3,s4,s5) values(1,'d1',1,1,'1','2024-01-02',1)
insert into sg1(time,device,s1,s2) values(2,'d1',2,2)
insert into sg1(time,device,s1,s2) values(3,'d1',3,3)
insert into sg1(time,device,s1,s2) values(4,'d1',4,4)
insert into sg1(time,device,s1,s2) values(5,'d1',5,5)
insert into sg1(time,device,s1,s2) values(6,'d1',6,6)
insert into sg1(time,device,s1,s2) values(7,'d1',7,7)
insert into sg1(time,device,s1,s2) values(8,'d1',8,8)
insert into sg1(time,device,s1,s2) values(9,'d1',9,9)
USE test
select s1 from sg1 where (time > 4 and s1 <= 6) or (s2 > 3 and time <= 5)
USE test
select s1 from sg1 where (time > 4 and s1 <= 6) and (s2 > 3 and time <= 5)
USE test
select s1 from sg1 where s3 = '1'
select s1 from sg1 where s4 = CAST('2024-01-01' AS DATE)
select s1 from sg1 where s5 = 1
select s1 from sg1 where s3 != '1'
select s1 from sg1 where s4 != CAST('2024-01-01' AS DATE)
select s1 from sg1 where s5 != 1
USE test
select s1 from sg1 where s3 > '0'
select s1 from sg1 where s4 > CAST('2024-01-01' AS DATE)
select s1 from sg1 where s5 > 0
select s1 from sg1 where s3 < '1'
select s1 from sg1 where s4 < CAST('2024-01-02' AS DATE)
select s1 from sg1 where s5 < 1
select s1 from sg1 where s3 >= '1'
select s1 from sg1 where s4 >= CAST('2024-01-01' AS DATE)
select s1 from sg1 where s5 >= 1
select s1 from sg1 where s3 <= '1'
select s1 from sg1 where s4 <= CAST('2024-01-01' AS DATE)
select s1 from sg1 where s5 <= 1
USE test
select s1 from sg1 where s3 = '1'
select s1 from sg1 where s3 = '1'
select s1 from sg1 where s4 = CAST('2024-01-01' AS DATE)
select s1 from sg1 where s5 = 1
