CREATE DATABASE root.db
CREATE TIMESERIES root.db.d1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.db.d1.s2 WITH DATATYPE=INT64, ENCODING=PLAIN
CREATE TIMESERIES root.db.d1.s3 WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.db.d1.s4 WITH DATATYPE=FLOAT, ENCODING=PLAIN
CREATE TIMESERIES root.db.d1.s5 WITH DATATYPE=DOUBLE, ENCODING=PLAIN
CREATE TIMESERIES root.db.d1.s6 WITH DATATYPE=TEXT, ENCODING=PLAIN
CREATE TIMESERIES root.db.d2.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.db.d2.s2 WITH DATATYPE=INT64, ENCODING=PLAIN
CREATE TIMESERIES root.db.d2.s4 WITH DATATYPE=FLOAT, ENCODING=PLAIN
CREATE TIMESERIES root.db.d2.s5 WITH DATATYPE=DOUBLE, ENCODING=PLAIN
INSERT INTO root.db.d1(timestamp,s1,s2,s3,s4,s5,s6) values(1, 1, 1, true, 1, 1, "1")
INSERT INTO root.db.d1(timestamp,s1,s2,s3,s4,s5,s6) values(2, 2, 2, false, 2, 2, "2")
INSERT INTO root.db.d1(timestamp,s1,s2,s3,s4,s5,s6) values(3, 3, 2, false, 3, 2, "2")
INSERT INTO root.db.d1(timestamp,s1,s2,s3,s4,s5,s6) values(10000000000, 4, 1, true, 4, 1, "1")
INSERT INTO root.db.d1(timestamp,s1,s2,s3,s4,s5,s6) values(10000000001, 5, 1, true, 5, 1, "1")
INSERT INTO root.db.d2(timestamp,s1,s2,s4,s5) values(1, 1, 2, 3, 4)
INSERT INTO root.db.d2(timestamp,s1,s2,s4,s5) values(2, 1, 2, 3, 4)
INSERT INTO root.db.d2(timestamp,s1,s2,s4,s5) values(10000000000, 1, 2, 3, 4)
INSERT INTO root.db.d2(timestamp,s1,s2,s4,s5) values(10000000001, 1, 2, 3, 4)
INSERT INTO root.db.d2(timestamp,s1,s2,s4,s5) values(10000000002, 1, 2, 3, 4)
flush
SELECT stddev(s3) FROM root.db.d1
SELECT stddev(s6) FROM root.db.d1
SELECT stddev_pop(s3) FROM root.db.d1
SELECT stddev_pop(s6) FROM root.db.d1
SELECT stddev_samp(s3) FROM root.db.d1
SELECT stddev_samp(s6) FROM root.db.d1
SELECT variance(s3) FROM root.db.d1
SELECT variance(s6) FROM root.db.d1
SELECT var_pop(s3) FROM root.db.d1
SELECT var_pop(s6) FROM root.db.d1
SELECT var_samp(s3) FROM root.db.d1
SELECT var_samp(s6) FROM root.db.d1
select stddev(s1),stddev(s2),stddev(s4),stddev(s5) from root.db.d1
select stddev(s1),stddev(s2),stddev(s4),stddev(s5) from root.db.d1 where time < 10
select stddev_pop(s1),stddev_pop(s2),stddev_pop(s4),stddev_pop(s5) from root.db.d1
select stddev_pop(s1),stddev_pop(s2),stddev_pop(s4),stddev_pop(s5) from root.db.d1 where time < 10
select stddev_samp(s1),stddev_samp(s2),stddev_samp(s4),stddev_samp(s5) from root.db.d1
select stddev_samp(s1),stddev_samp(s2),stddev_samp(s4),stddev_samp(s5) from root.db.d1 where time < 10
select variance(s1),variance(s2),variance(s4),variance(s5) from root.db.d1
select variance(s1),variance(s2),variance(s4),variance(s5) from root.db.d1 where time < 10
select var_pop(s1),var_pop(s2),var_pop(s4),var_pop(s5) from root.db.d1
select var_pop(s1),var_pop(s2),var_pop(s4),var_pop(s5) from root.db.d1 where time < 10
select var_samp(s1),var_samp(s2),var_samp(s4),var_samp(s5) from root.db.d1
select var_samp(s1),var_samp(s2),var_samp(s4),var_samp(s5) from root.db.d1 where time < 10
select stddev(s1),stddev(s2),stddev(s4),stddev(s5) from root.db.d1 align by device
select stddev(s1),stddev(s2),stddev(s4),stddev(s5) from root.db.d1 where time < 10 align by device
select stddev_pop(s1),stddev_pop(s2),stddev_pop(s4),stddev_pop(s5) from root.db.d1 align by device
select stddev_pop(s1),stddev_pop(s2),stddev_pop(s4),stddev_pop(s5) from root.db.d1 where time < 10 align by device
select stddev_samp(s1),stddev_samp(s2),stddev_samp(s4),stddev_samp(s5) from root.db.d1 align by device
select stddev_samp(s1),stddev_samp(s2),stddev_samp(s4),stddev_samp(s5) from root.db.d1 where time < 10 align by device
select variance(s1),variance(s2),variance(s4),variance(s5) from root.db.d1 align by device
select variance(s1),variance(s2),variance(s4),variance(s5) from root.db.d1 where time < 10 align by device
select var_pop(s1),var_pop(s2),var_pop(s4),var_pop(s5) from root.db.d1 align by device
select var_pop(s1),var_pop(s2),var_pop(s4),var_pop(s5) from root.db.d1 where time < 10 align by device
select var_samp(s1),var_samp(s2),var_samp(s4),var_samp(s5) from root.db.d1 align by device
select var_samp(s1),var_samp(s2),var_samp(s4),var_samp(s5) from root.db.d1 where time < 10 align by device
select stddev(s1) from root.db.d1 having stddev(s2)>0
select stddev_pop(s1) from root.db.d1 having stddev_pop(s2)>0
select stddev_samp(s1) from root.db.d1 having stddev_samp(s2)>0
select variance(s1) from root.db.d1 having variance(s2)>0
select var_pop(s1) from root.db.d1 having var_pop(s2)>0
select var_samp(s1) from root.db.d1 having var_samp(s2)>0
select stddev(s1),stddev(s2),stddev(s4),stddev(s5) from root.db.* group by level = 0
select stddev_pop(s1),stddev_pop(s2),stddev_pop(s4),stddev_pop(s5) from root.db.* group by level = 0
select stddev_samp(s1),stddev_samp(s2),stddev_samp(s4),stddev_samp(s5) from root.db.* group by level = 0
select variance(s1),variance(s2),variance(s4),variance(s5) from root.db.* group by level = 0
select var_pop(s1),var_pop(s2),var_pop(s4),var_pop(s5) from root.db.* group by level = 0
select var_samp(s1),var_samp(s2),var_samp(s4),var_samp(s5) from root.db.* group by level = 0
