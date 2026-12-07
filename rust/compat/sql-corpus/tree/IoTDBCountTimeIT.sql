CREATE DATABASE root.db
CREATE TIMESERIES root.db.d1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.db.d1.s2 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.db.d2.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.db.d2.s2 WITH DATATYPE=INT32, ENCODING=PLAIN
INSERT INTO root.db.d1(time, s1) VALUES(1, 1)
INSERT INTO root.db.d1(time, s2) VALUES(2, 2)
INSERT INTO root.db.d2(time, s2) VALUES(1, 1)
CREATE DATABASE root.downsampling
CREATE TIMESERIES root.downsampling.d1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.downsampling.d1.s2 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.downsampling.d2.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.downsampling.d2.s2 WITH DATATYPE=INT32, ENCODING=PLAIN
INSERT INTO root.downsampling.d1(time, s1) VALUES(0, 0), (4,4), (5,5), (8,8)
INSERT INTO root.downsampling.d1(time, s2) VALUES(1, 1), (2,2), (5,5), (7,7), (8,8), (9,9)
INSERT INTO root.downsampling.d2(time, s1) VALUES(1, 1), (2,2), (5,5), (7,7), (8,8)
INSERT INTO root.downsampling.d2(time, s2) VALUES(0, 0), (4,4), (5,5), (8,8)
CREATE DATABASE root.variation
CREATE TIMESERIES root.variation.d1.state WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.variation.d1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.variation.d2.state WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.variation.d2.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
INSERT INTO root.variation.d1(time, state) VALUES(0,0), (1,0), (3,0), (4,0),(5,1),(6,1)
INSERT INTO root.variation.d1(time, s1) VALUES(0,0), (2,2), (3,3), (6,6)
INSERT INTO root.variation.d2(time, state) VALUES(0,0), (2,1), (3,1), (4,1), (6,1)
INSERT INTO root.variation.d2(time, s1) VALUES(1,1), (2,2), (3,3)
CREATE DATABASE root.session
CREATE TIMESERIES root.session.d1.state WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.session.d1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.session.d2.state WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.session.d2.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
INSERT INTO root.session.d1(time, state) VALUES(0,0), (1,0), (20,0), (23,0),(40,0),(55,1),(56,1)
INSERT INTO root.session.d1(time, s1) VALUES(0,0), (20,2), (23,3), (56,6)
INSERT INTO root.session.d2(time, state) VALUES(0,0), (20,1), (23,1), (40,1), (56,1)
INSERT INTO root.session.d2(time, s1) VALUES(1,1), (20,2), (23,3)
CREATE DATABASE root.condition
CREATE TIMESERIES root.condition.d1.state WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.condition.d1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.condition.d1.s2 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.condition.d2.state WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.condition.d2.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
INSERT INTO root.condition.d1(time, state) VALUES(0,0), (1,1), (23,1),(40,0),(55,1),(56,1)
INSERT INTO root.condition.d1(time, s1) VALUES(0,0), (23,3), (56,6)
INSERT INTO root.condition.d1(time, s2) VALUES(0,0), (1,1), (20,2), (23,3)
INSERT INTO root.condition.d2(time, state) VALUES(0,0), (20,1), (23,1), (40,1), (56,1)
INSERT INTO root.condition.d2(time, s1) VALUES(1,1), (20,2), (23,3)
CREATE DATABASE root.having
CREATE TIMESERIES root.having.d1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.having.d1.s2 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.having.d2.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.having.d2.s2 WITH DATATYPE=INT32, ENCODING=PLAIN
INSERT INTO root.having.d1(time, s1) VALUES(0, 0), (4,4), (5,5), (8,8)
INSERT INTO root.having.d1(time, s2) VALUES(1, 1), (2,2), (5,5), (7,7), (8,8), (9,9)
INSERT INTO root.having.d2(time, s1) VALUES(1, 1), (2,2), (5,5), (7,7), (8,8), (9,9)
INSERT INTO root.having.d2(time, s2) VALUES(0, 0), (4,4), (5,5), (8,8)
FLUSH
SELECT COUNT_TIME(*) FROM root.db.**
SELECT COUNT_TIME(*) FROM root.db.d1, root.db.d2
select count_time(*) from root.db.** align by device
select count_time(*) from root.db.d1,root.db.d2 align by device
select __endTime, count_time(*) from root.variation.d1 group by variation(state, 0, ignoreNull=False)
select __endTime, count_time(*) from root.variation.** group by variation(state, 0, ignoreNull=False) align by device
select __endTime, count_time(*) from root.variation.d1,root.variation.d2 group by variation(state, 0, ignoreNull=False) align by device
select __endTime, count_time(*) from root.variation.d2,root.variation.d1 group by variation(state, 0, ignoreNull=False) align by device
select __endTime, count_time(*) from root.session.** group by session(10ms)
select __endTime, count_time(*) from root.session.d1,root.session.d2 group by session(10ms)
select __endTime, count_time(*) from root.session.d2,root.session.d1 group by session(10ms)
select __endTime, count_time(*) from root.session.** group by session(10ms) align by device
select __endTime, count_time(*) from root.session.d1,root.session.d2 group by session(10ms) align by device
select __endTime, count_time(*) from root.session.d2,root.session.d1 group by session(10ms) align by device
select count_time(*) from root.condition.d1 group by condition(state=1, KEEP>=2, ignoreNull=false)
select count_time(*) from root.condition.** group by condition(state=1, KEEP>=2, ignoreNull=false) align by device
select count_time(*) from root.condition.d1,root.condition.d2 group by condition(state=1, KEEP>=2, ignoreNull=false) align by device
select count_time(*) from root.condition.d2,root.condition.d1 group by condition(state=1, KEEP>=2, ignoreNull=false) align by device
SELECT COUNT_TIME(s1) FROM root.db.**
