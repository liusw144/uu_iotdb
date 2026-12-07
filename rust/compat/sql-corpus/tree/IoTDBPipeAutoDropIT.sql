insert into root.db.d1(time, s1) values (1, 1)
select count(*) from root.db.**
show pipes
create database root.other
insert into root.other.d1(time, s1) values (1, 1)
create database root.db
insert into root.db.d1(time, s1) values (1, 1)
flush
select count(*) from root.db.**
insert into root.db.d1(time, s1) values (1000, 1), (2000, 2), (3000, 3), (4000, 4), (5000, 5)
select count(*) from root.db.**
show pipes
