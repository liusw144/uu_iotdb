insert into root.db.d1(time,s1) values(2,2)
insert into root.db.d1(time,s1) values(3,3)
flush
insert into root.db.d2(time,s1) values(5,5)
flush
insert into root.db.d1(time,s1) values(4,4)
flush
insert into root.db.d2(time,s1) values(1,1)
insert into root.db.d1(time,s1) values(3,30)
insert into root.db.d1(time,s1) values(4,40)
flush
insert into root.db.d2(time,s1) values(2,2)
insert into root.db.d1(time,s1) values(4,400)
flush
select s1 from root.db.d1
