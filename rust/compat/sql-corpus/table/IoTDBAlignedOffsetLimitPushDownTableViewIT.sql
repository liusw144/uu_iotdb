insert into root.db.d1(time,s1,s2) aligned values(1,1,1)
insert into root.db.d1(time,s1,s2) aligned values(2,2,2)
insert into root.db.d1(time,s1,s2) aligned values(3,3,3)
insert into root.db.d1(time,s1,s2) aligned values(4,4,4)
insert into root.db.d1(time,s1,s2) aligned values(5,5,null)
insert into root.db.d1(time,s1,s2) aligned values(6,6,null)
insert into root.db.d1(time,s1,s2) aligned values(7,7,7)
flush
CREATE DATABASE IF NOT EXISTS db
CREATE VIEW table0 (device string tag, s1 double field, s2 double field) as root.db.**
select Time,s1 from table0 where device='d1' and time >= 3 limit 2
select Time,s1,s2 from table0 where device='d1' and time >= 1 offset 5
