flush
flush
insert into root.db.d1(time, s1) values (2010-01-01T10:00:00+08:00, 1)
insert into root.db.d1(time, s1) values (2010-01-02T10:00:00+08:00, 2)
flush
select count(*) from root.db.**
insert into root.db.d1(time, s1) values (3, 3)
insert into root.db.d1(time, s1) values (4, 4)
insert into root.db.d1(time, s1) values (5, 5)
insert into root.db.d1(time, s1) values (6, 6)
insert into root.db.d1(time, s1) values (7, 7)
insert into root.db.d1(time, s1) values (8, 8)
flush
select count(*) from root.db.**
flush
flush
insert into root.db.d1(time, s1) values (1, 1)
insert into root.db.d1(time, s2) values (1, 1)
insert into root.db.d1(time, s3) values (1, 1)
insert into root.db.d1(time, s4) values (1, 1)
insert into root.db.d1(time, s5) values (1, 1)
flush
