flush
flush
insert into root.db1.d1 (time, at1) values (1, 10)
insert into root.db2.d1 (time, at1) values (1, 20)
flush
insert into root.db1.d1 (time, at1) values (2, 11)
insert into root.db2.d1 (time, at1) values (2, 21)
flush
select count(*) from root.db*.**
flush
flush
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
flush
flush
insert into root.db.d1 (time, at1) values (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)
insert into root.db.d2 (time, at1) values (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)
flush
flush
select count(*) from root.db.**
select count(*) from root.db.**
flush
flush
insert into root.db.d1 (time, at1) values (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)
insert into root.db.d2 (time, at1) values (6, 6), (7, 7), (8, 8), (9, 9), (10, 10)
flush
select count(*) from root.db.**
insert into root.db.d3 (time, at1) values (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)
flush
select count(*) from root.db.**
insert into root.db.d4 (time, at1) values (6, 6), (7, 7), (8, 8), (9, 9), (10, 10)
flush
select count(*) from root.db.**
flush
flush
insert into root.db.d1 (time, at1) values (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)
insert into root.db.d2 (time, at1) values (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)
flush
select count(*) from root.db.**
select count(*) from root.db.**
flush
flush
insert into root.db.d1 (time, at1, at2) values (1, 1, 2), (2, 3, 4)
insert into root.db1.d1 (time, at1, at2) values (1, 1, 2), (2, 3, 4)
flush
insert into root.db.d1 (time, at1, at2) values (3, 1, 2), (4, 3, 4)
flush
flush
select count(*) from root.db.** group by level=0
flush
flush
insert into root.db.d1 (time, at1, at2) values (1, 1, 2), (3, 3, 4)
flush
insert into root.db.d1 (time, at1) values (5, 1), (16, 3)
insert into root.db.d1 (time, at1, at2) values (5, 1, 2), (6, 3, 4)
flush
select count(at1) from root.db.d1 where time >= 2 and time <= 10
alter pipe p3 modify extractor ('history.enable'='true','start-time'='now','end-time'='now','history.start-time'='now','history.end-time'='now')
alter pipe p3 modify extractor ('extractor.history.enable'='true','extractor.start-time'='now','extractor.end-time'='now','extractor.history.start-time'='now','extractor.history.end-time'='now')
alter pipe p3 modify source ('extractor.history.enable'='true','source.start-time'='now','source.end-time'='now','source.history.start-time'='now','source.history.end-time'='now')
count timeseries root.db*.**
