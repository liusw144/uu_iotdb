CREATE DATABASE IF NOT EXISTS db
CREATE TABLE table0 (device string tag, s1 double field, s2 double field)
insert into table0(device,time,s1,s2) values('d1',1,1,1)
insert into table0(device,time,s1,s2) values('d1',2,2,2)
insert into table0(device,time,s1,s2) values('d1',3,3,3)
insert into table0(device,time,s1,s2) values('d1',4,4,4)
insert into table0(device,time,s1,s2) values('d1',5,5,null)
insert into table0(device,time,s1,s2) values('d1',6,6,null)
insert into table0(device,time,s1,s2) values('d1',7,7,7)
flush
select Time,s1 from table0 where device='d1' and time >= 3 limit 2
select Time,s1,s2 from table0 where device='d1' and time >= 1 offset 5
