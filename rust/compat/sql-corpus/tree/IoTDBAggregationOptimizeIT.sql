CREATE DATABASE root.test
CREATE TIMESERIES root.test.1region_d1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.test.1region_d1.s2 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.test.1region_d2.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.test.1region_d2.s2 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.test.2region_d1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.test.2region_d1.s2 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.test.2region_d2.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.test.2region_d2.s2 WITH DATATYPE=INT32, ENCODING=PLAIN
INSERT INTO root.test.1region_d1(timestamp,s1,s2) values(1, 1, 1)
INSERT INTO root.test.1region_d2(timestamp,s1,s2) values(1, 1, 1)
INSERT INTO root.test.1region_d1(timestamp,s1,s2) values(2, 2, 2)
INSERT INTO root.test.1region_d2(timestamp,s1,s2) values(2, 2, 2)
INSERT INTO root.test.2region_d1(timestamp,s1,s2) values(1, 1, 1)
INSERT INTO root.test.2region_d2(timestamp,s1,s2) values(1, 1, 1)
INSERT INTO root.test.2region_d1(timestamp,s1,s2) values(1000000000000, 1, 1)
INSERT INTO root.test.2region_d2(timestamp,s1,s2) values(1000000000000, 1, 1)
flush
select count(s1), count(s2) from root.test.1region_d1, root.test.1region_d2
select count(s1) from root.test.1region_d1, root.test.2region_d2
select count(s1),count(s2) from root.test.2region_d1
select count(s1),count(s2) from root.test.**
select count(1region_d1.s1),sum(1region_d1.s1),avg(1region_d1.s1),extreme(1region_d1.s1),max_value(1region_d1.s1),min_value(1region_d1.s1),first_value(1region_d1.s1),last_value(1region_d1.s1),max_time(1region_d1.s1),min_time(1region_d1.s1),count(2region_d1.s1),time_duration(2region_d1.s1) from root.test
