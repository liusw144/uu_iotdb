flush
flush
flush
insert into root.db.d1(time, s1) values (2010-01-01T10:00:00+08:00, 1)
insert into root.db.d1(time, s1) values (2010-01-02T10:00:00+08:00, 2)
flush
select count(*) from root.db.**
insert into root.db.d1(time, s1) values (now(), 3)
insert into root.db.d1(time, s1) values (now(), 4)
insert into root.db.d1(time, s1) values (now(), 5)
insert into root.db.d1(time, s1) values (now(), 6)
insert into root.db.d1(time, s1) values (now(), 7)
insert into root.db.d1(time, s1) values (now(), 8)
flush
select count(*) from root.db.**
flush
flush
flush
