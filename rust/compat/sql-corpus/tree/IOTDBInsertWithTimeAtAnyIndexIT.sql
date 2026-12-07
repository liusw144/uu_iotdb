insert into root.db.d1(s1, s2, time) aligned values (2, 3, 1)
insert into root.db.d1(s1, time, s2) aligned values (20, 10, 30)
insert into root.db.d1(`time`, s1, s2) aligned values (100, 200, 300)
select s1 from root.db.d1
insert into root.db.d1(s1, s2, time, time) aligned values (2, 3, 1, 1)
