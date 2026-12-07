insert into root.db.d1(time,s1,s2) aligned values(1,1,1)
insert into root.db.d1(time,s1,s2) aligned values(2,2,2)
insert into root.db.d1(time,s1,s2) aligned values(3,3,3)
insert into root.db.d1(time,s1,s2) aligned values(4,4,4)
insert into root.db.d1(time,s1,s2) aligned values(5,5,null)
insert into root.db.d1(time,s1,s2) aligned values(6,6,null)
insert into root.db.d1(time,s1,s2) aligned values(7,7,7)
flush
select s1 from root.db.d1 where time >= 3 limit 2
select * from root.db.d1 where time >= 1 offset 5
