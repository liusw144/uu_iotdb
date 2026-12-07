insert into root.db.d1(time, s1) values (1, 1)
select count(*) from root.db.**
insert into root.db.d1(time, s1) values (2, 2)
select count(*) from root.db.**
insert into root.db.d1(time, s1) values (1, 1)
select count(*) from root.db.**
insert into root.db.d1(time, s1) values (2, 2)
flush
select count(*) from root.db.**
insert into root.db.d1(time, s1) values (3, 3)
flush
select count(*) from root.db.**
insert into root.db.d1(time, s1) values (1, 1)
insert into root.db.d1(time, s1) values (3, 1)
flush
delete from root.db.d1.s1 where time > 2
select count(*) from root.db.**
insert into root.db.d1(time, s1) values (2, 2)
flush
select count(s1) from root.db.d1
create timeseries root.db.d1.s2 with datatype=BOOLEAN,encoding=PLAIN
create database root.test1
count timeseries
count databases
insert into root.db.d1(time, s1) values (3, 3)
flush
select count(s1) from root.db.d1
