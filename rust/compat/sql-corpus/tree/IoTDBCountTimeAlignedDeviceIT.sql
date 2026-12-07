CREATE DATABASE root.aligned
CREATE ALIGNED TIMESERIES root.aligned.db.d1(s1 INT32, s2 INT32)
CREATE ALIGNED TIMESERIES root.aligned.db.d2(s1 INT32, s2 INT32)
INSERT INTO root.aligned.db.d1(time, s1, s2) ALIGNED VALUES(1, 1, null), (2, null, 2)
INSERT INTO root.aligned.db.d2(time, s1, s2) ALIGNED VALUES(1, null, 1)
CREATE ALIGNED TIMESERIES root.aligned.downsampling.d1(s1 INT32, s2 INT32)
CREATE ALIGNED TIMESERIES root.aligned.downsampling.d2(s1 INT32, s2 INT32)
INSERT INTO root.aligned.downsampling.d1(time, s1, s2) ALIGNED VALUES(0, 0, null), (1, null, 1), (2, null, 2), (4,4,null), (5,5,5), (7,null,7), (8,8,8), (9,null,9)
INSERT INTO root.aligned.downsampling.d2(time, s1, s2) ALIGNED VALUES(0,null,0), (1, 1, null), (2,2,null), (4,null,4), (5,5,5), (7,7,null), (8,8,8)
CREATE ALIGNED TIMESERIES root.aligned.variation.d1(state INT32, s1 INT32)
CREATE ALIGNED TIMESERIES root.aligned.variation.d2(state INT32, s1 INT32)
INSERT INTO root.aligned.variation.d1(time, state, s1) ALIGNED VALUES(0,0,0), (1,0,null), (2,null,2), (3,0,3), (4,0,null),(5,1,null),(6,1,6)
INSERT INTO root.aligned.variation.d2(time, state, s1) ALIGNED VALUES(0,0,null), (1,null,1), (2,1,2), (3,1,3), (4,1,null), (6,1,null)
CREATE ALIGNED TIMESERIES root.aligned.session.d1(state INT32, s1 INT32)
CREATE ALIGNED TIMESERIES root.aligned.session.d2(state INT32, s1 INT32)
INSERT INTO root.aligned.session.d1(time, state, s1) ALIGNED VALUES(0,0,0), (1,0,null), (20,0,2), (23,0,3),(40,0,null),(55,1,null),(56,1,6)
INSERT INTO root.aligned.session.d2(time, state, s1) ALIGNED VALUES(0,0,null), (1,null,1), (20,1,2), (23,1,3), (40,1,null), (56,1,null)
CREATE ALIGNED TIMESERIES root.aligned.condition.d1(state INT32, s1 INT32, s2 INT32)
CREATE ALIGNED TIMESERIES root.aligned.condition.d2(state INT32, s1 INT32)
INSERT INTO root.aligned.condition.d1(time, state, s1, s2) ALIGNED VALUES(0,0,0,0), (1,1,null,1), (20,null,null,2), (23,1,3,3),(40,0,null,null),(55,1,null,null),(56,1,null,6)
INSERT INTO root.aligned.condition.d2(time, state, s1) ALIGNED VALUES(0,0,null), (1,null,1), (20,1,2), (23,1,3), (40,1,null), (56,1,null)
CREATE ALIGNED TIMESERIES root.aligned.having.d1(s1 INT32, s2 INT32)
CREATE ALIGNED TIMESERIES root.aligned.having.d2(s1 INT32, s2 INT32)
INSERT INTO root.aligned.having.d1(time, s1, s2) ALIGNED VALUES(0,0,null), (1,null,1), (2,null,2), (4,4,null), (5,5,5), (7,null,7), (8,8,8), (9,null,9)
INSERT INTO root.aligned.having.d2(time, s1, s2) ALIGNED VALUES(0,null,0), (1,1,null), (2,2,null), (4,null,4), (5,5,5), (7,7,null), (8,8,8), (9,9,null)
CREATE ALIGNED TIMESERIES root.aligned.delete.d1(s1 INT32, s2 INT32)
CREATE ALIGNED TIMESERIES root.aligned.delete.d2(s1 INT32, s2 INT32)
INSERT INTO root.aligned.delete.d1(time, s1, s2) ALIGNED VALUES(1, 1, null), (2, null, 2)
INSERT INTO root.aligned.delete.d2(time, s1, s2) ALIGNED VALUES(1, null, 1)
DELETE FROM root.aligned.delete.** where time < 2
create aligned timeseries root.aligned.null.d1(s1 double,s2 double,s3 double)
insert into root.aligned.null.d1(time,s1) values(1,null)
insert into root.aligned.null.d1(time,s1) values(2,null)
insert into root.aligned.null.d1(time,s1) values(3,null)
SELECT COUNT_TIME(*) FROM root.aligned.db.**
SELECT COUNT_TIME(*) FROM root.aligned.db.d1, root.aligned.db.d2
select count_time(*) from root.aligned.db.** align by device
select count_time(*) from root.aligned.db.d1,root.aligned.db.d2 align by device
select __endTime, count_time(*) from root.aligned.variation.d1 group by variation(state, 0, ignoreNull=False)
select __endTime, count_time(*) from root.aligned.variation.** group by variation(state, 0, ignoreNull=False) align by device
select __endTime, count_time(*) from root.aligned.variation.d1,root.aligned.variation.d2 group by variation(state, 0, ignoreNull=False) align by device
select __endTime, count_time(*) from root.aligned.variation.d2,root.aligned.variation.d1 group by variation(state, 0, ignoreNull=False) align by device
select __endTime, count_time(*) from root.aligned.session.** group by session(10ms)
select __endTime, count_time(*) from root.aligned.session.d1,root.aligned.session.d2 group by session(10ms)
select __endTime, count_time(*) from root.aligned.session.d2,root.aligned.session.d1 group by session(10ms)
select __endTime, count_time(*) from root.aligned.session.** group by session(10ms) align by device
select __endTime, count_time(*) from root.aligned.session.d1,root.aligned.session.d2 group by session(10ms) align by device
select __endTime, count_time(*) from root.aligned.session.d2,root.aligned.session.d1 group by session(10ms) align by device
select count_time(*) from root.aligned.condition.d1 group by condition(state=1, KEEP>=2, ignoreNull=false)
select count_time(*) from root.aligned.condition.** group by condition(state=1, KEEP>=2, ignoreNull=false) align by device
select count_time(*) from root.aligned.condition.d1,root.aligned.condition.d2 group by condition(state=1, KEEP>=2, ignoreNull=false) align by device
select count_time(*) from root.aligned.condition.d2,root.aligned.condition.d1 group by condition(state=1, KEEP>=2, ignoreNull=false) align by device
SELECT COUNT_TIME(*) FROM root.aligned.delete.**
SELECT COUNT_TIME(*) FROM root.aligned.delete.d1, root.aligned.delete.d2
select count_time(*) from root.aligned.delete.** align by device
select count_time(*) from root.aligned.delete.d1,root.aligned.delete.d2 align by device
SELECT COUNT_TIME(*) FROM root.aligned.null.**
SELECT COUNT_TIME(*) FROM root.aligned.null.d1, root.aligned.null.d2
