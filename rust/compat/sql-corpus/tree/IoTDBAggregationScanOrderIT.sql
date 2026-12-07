insert into root.sg1.d1(time, s1) values (12, 12)
flush
insert into root.sg1.d1(time, s2) values (30, 30)
flush
insert into root.sg1.d1(time, s1) values (0, 0)
insert into root.sg1.d1(time, s1) values (8, 8)
flush
insert into root.sg1.d1(time, s1) values (0, 0)
insert into root.sg1.d1(time, s1) values (10, 10)
flush
insert into root.sg1.d1(time, s1) values (17, 17)
insert into root.sg1.d1(time, s1) values (20, 20)
flush
insert into root.sg1.d2(time, s1) aligned values (12, 12)
flush
insert into root.sg1.d2(time, s2) aligned values (30, 30)
flush
insert into root.sg1.d2(time, s1) aligned values (0, 0)
insert into root.sg1.d2(time, s1) aligned values (8, 8)
flush
insert into root.sg1.d2(time, s1) aligned values (0, 0)
insert into root.sg1.d2(time, s1) aligned values (10, 10)
flush
insert into root.sg1.d2(time, s1) aligned values (17, 17)
insert into root.sg1.d2(time, s1) aligned values (20, 20)
flush
select first_value(s1), last_value(s1) from root.sg1.d1
select first_value(s1), last_value(s1) from root.sg1.d2
