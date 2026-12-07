insert into root.db.d1(time, s1) values (2010-01-01T10:00:00+08:00, 1)
insert into root.db.d1(time, s1) values (2010-01-02T10:00:00+08:00, 2)
flush
select count(*) from root.db.**
insert into root.db.d1(time, s1) values (now(), 3)
flush
select count(*) from root.db.**
insert into root.db.d1(time, s1) values (2010-01-01T10:00:00+08:00, 1)
insert into root.db.d1(time, s1) values (2010-01-02T10:00:00+08:00, 2)
flush
select count(*) from root.db.**
insert into root.db.d1(time, s1) values (now(), 3)
flush
select count(*) from root.db.**
insert into root.db.d1(time, s1) values (1, 1)
flush
insert into root.db.d1(time, s1) values (2, 2)
flush
select count(*) from root.db.d1
insert into root.db.d2(time, s1) values (1, 1)
flush
select count(*) from root.db.d2
flush
insert into root.db.d1(time, s1) values (1, 1)
flush
insert into root.db.d1(time, s1) values (2, 2)
flush
select count(*) from root.db.d1
insert into root.db.d2(time, s1) values (1, 1)
flush
select count(*) from root.db.d2
flush
select count(*) from root.db.d1
flush
select count(*) from root.db.d1
flush
select count(*) from root.db.d1
flush
select count(*) from root.db.**
insert into root.db.d1(time, s1) values (0, 1)
insert into root.db.d1(time, s1) values (-1, 2)
insert into root.db.d1(time, s1) values (1960-01-02T10:00:00+08:00, 2)
flush
select count(*) from root.db.**
insert into root.db.d1(time, s1) values (-122, 3)
insert into root.db.d1(time, s1) values (-123, 3), (now(), 3)
flush
select count(*) from root.db.**
