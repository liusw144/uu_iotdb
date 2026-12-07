insert into root.nonAligned.1TS (time, s_float) values (now(), 0.5)
insert into root.nonAligned.100TS (time, s_float) values (now(), 0.5)
insert into root.nonAligned.1000TS (time, s_float) values (now(), 0.5)
insert into root.nonAligned.`1(TS)` (time, s_float) values (now(), 0.5)
insert into root.nonAligned.6TS.`6` (time, `s_float(1)`, `s_int(1)`, `s_double(1)`, `s_long(1)`, `s_text(1)`, `s_bool(1)`) values (now(), 0.5, 1, 1.5, 2, "text1", true)
insert into root.aligned.1TS (time, s_float) aligned values (now(), 0.5)
insert into root.aligned.100TS (time, s_float) aligned values (now(), 0.5)
insert into root.aligned.1000TS (time, s_float) aligned values (now(), 0.5)
insert into root.aligned.`1(TS)` (time, s_float) aligned values (now(), 0.5)
insert into root.aligned.6TS.`6` (time, `s_float(1)`, `s_int(1)`, `s_double(1)`, `s_long(1)`, `s_text(1)`, `s_bool(1)`) aligned values (now(), 0.5, 1, 1.5, 2, "text1", true)
flush
show devices root.nonAligned.**
show devices root.aligned.**
insert into root.db1.d1 (time, at1) values (1, 10)
insert into root.db2.d1 (time, at1) values (1, 20)
flush
insert into root.db1.d1 (time, at1) values (2, 11)
insert into root.db2.d1 (time, at1) values (2, 21)
flush
select count(*) from root.db*.**
insert into root.db.d1 (time, at1) values (1, 10)
insert into root.db.d2 (time, at1) values (1, 20)
insert into root.db.d3 (time, at1) values (1, 30)
insert into root.db.d4 (time, at1) values (1, 40)
flush
insert into root.db.d1 (time, at1) values (2, 11)
insert into root.db.d2 (time, at1) values (2, 21)
insert into root.db.d3 (time, at1) values (2, 31)
insert into root.db.d4 (time, at1) values (2, 41), (3, 51)
select count(*) from root.db.** where time <= 1
select count(*) from root.db.** where time >= 2
insert into root.db.d1 (time, at1) values (1000, 1), (2000, 2), (3000, 3), (4000, 4), (5000, 5)
insert into root.db.d2 (time, at1) values (1000, 1), (2000, 2), (3000, 3), (4000, 4), (5000, 5)
flush
select count(*) from root.db.**
select count(*) from root.db.**
flush
flush
insert into root.db.d1 (time, at1) values (1000, 1), (2000, 2), (3000, 3), (4000, 4), (5000, 5)
insert into root.db.d2 (time, at1) values (6000, 6), (7000, 7), (8000, 8), (9000, 9), (10000, 10)
flush
select count(at1) from root.db.d1
insert into root.db.d3 (time, at1) values (1000, 1), (2000, 2), (3000, 3), (4000, 4), (5000, 5)
flush
select count(at1) from root.db.d1, root.db.d3
select count(at1) from root.db.d1, root.db.d3, root.db.d5
insert into root.db.d4 (time, at1) values (6000, 6), (7000, 7), (8000, 8), (9000, 9), (10000, 10)
flush
select count(at1) from root.db.d1, root.db.d3, root.db.d5
show timeseries root.db.d2.**
show timeseries root.db.d4.**
insert into root.db.history (time, at1) values (2000, 2), (3000, 3)
flush
show timeseries root.db.history.**
insert into root.db.realtime (time, at1) values (1000, 1), (2000, 2), (3000, 3)
select count(at1) from root.db.realtime
show timeseries root.db.history.**
insert into root.db.d1 (time, at1) values (1000, 1), (2000, 2), (3000, 3), (4000, 4), (5000, 5)
insert into root.db.d2 (time, at1) values (1000, 1), (2000, 2), (3000, 3), (4000, 4), (5000, 5)
flush
select count(*) from root.db.**
select count(*) from root.db.**
insert into root.db.d1 (time, at1, at2) values (1000, 1, 2), (2000, 3, 4)
insert into root.db1.d1 (time, at1, at2) values (1000, 1, 2), (2000, 3, 4)
flush
insert into root.db.d1 (time, at1, at2) values (3000, 1, 2), (4000, 3, 4)
flush
select count(*) from root.db.** group by level=0
insert into root.db.d1 (time, at1, at2) values (1000, 1, 2), (3000, 3, 4)
flush
insert into root.db1.d1 (time, at1, at2) values (1000, 1, 2), (3000, 3, 4)
flush
insert into root.db.d1 (time, at1) values (5000, 1), (16000, 3)
insert into root.db.d1 (time, at1, at2) values (5001, 1, 2), (6001, 3, 4)
flush
select count(at1) from root.db.d1 where time >= 2000 and time <= 10000
count timeseries root.**
