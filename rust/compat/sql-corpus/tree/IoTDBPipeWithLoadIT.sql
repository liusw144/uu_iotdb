insert into root.db.d1 (time, s1, s2, s3) values (1, 1, 1, 1), (3, 3, 3, 3)
insert into root.db.d2 (time, s1) values (1, 1), (3, 3)
insert into root.db.d3 (time, s1) values (1, 1), (3, 3)
insert into root.db.d4 (time, s1) values (1, 1), (3, 3)
flush
delete from root.db.d1.s2 where time <= 2
delete from root.db.d1.s3 where time >= 1 and time <= 3
delete from root.db.d3.** where time <= 2
delete from root.db.d4.** where time >= 1 and time <= 3
flush
count timeseries root.db.**
