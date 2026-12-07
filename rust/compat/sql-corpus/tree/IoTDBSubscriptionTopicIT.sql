flush
select count(*) from root.db.**
flush
select count(*) from root.db.**
insert into root.db.d1 (time, at1) values (1000, 1), (1500, 2), (2000, 3), (2500, 4), (3000, 5)
flush
select * from root.db.**
flush
select count(*) from root.db.**
flush
flush
insert into root.db.d1 (time, at1, at2) values (1000, 1, 2), (2000, 3, 4)
insert into root.db1.d1 (time, at1, at2) values (1000, 1, 2), (2000, 3, 4)
insert into root.db.d1 (time, at1, at2) values (3000, 1, 2), (4000, 3, 4)
flush
insert into root.db.d1 (time, at1, at2) values (1001, 1, 2), (2001, 3, 4)
insert into root.db1.d1 (time, at1, at2) values (1001, 1, 2), (2001, 3, 4)
insert into root.db.d1 (time, at1, at2) values (3001, 1, 2), (4001, 3, 4)
flush
select count(at1) from root.db.d1 where time >= 1500 and time <= 2500
