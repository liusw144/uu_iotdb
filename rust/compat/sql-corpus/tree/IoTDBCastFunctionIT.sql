CREATE DATABASE root.sg
CREATE TIMESERIES root.sg.d1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.sg.d1.s2 WITH DATATYPE=INT64, ENCODING=PLAIN
CREATE TIMESERIES root.sg.d1.s3 WITH DATATYPE=FLOAT, ENCODING=PLAIN
CREATE TIMESERIES root.sg.d1.s4 WITH DATATYPE=DOUBLE, ENCODING=PLAIN
CREATE TIMESERIES root.sg.d1.s5 WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.sg.d1.s6 WITH DATATYPE=TEXT, ENCODING=PLAIN
INSERT INTO root.sg.d1(timestamp,s1) values(0, 0)
INSERT INTO root.sg.d1(timestamp,s1) values(1, 1)
INSERT INTO root.sg.d1(timestamp,s1) values(2, 2)
INSERT INTO root.sg.d1(timestamp,s1) values(3, 3)
INSERT INTO root.sg.d1(timestamp,s2) values(0, 0)
INSERT INTO root.sg.d1(timestamp,s2) values(1, 1)
INSERT INTO root.sg.d1(timestamp,s2) values(2, 2)
INSERT INTO root.sg.d1(timestamp,s2) values(3, 3)
INSERT INTO root.sg.d1(timestamp,s3) values(0, 0)
INSERT INTO root.sg.d1(timestamp,s3) values(1, 1)
INSERT INTO root.sg.d1(timestamp,s3) values(2, 2.7)
INSERT INTO root.sg.d1(timestamp,s3) values(3, 3.33)
INSERT INTO root.sg.d1(timestamp,s4) values(0, 0)
INSERT INTO root.sg.d1(timestamp,s4) values(1, 1.0)
INSERT INTO root.sg.d1(timestamp,s4) values(2, 2.7)
INSERT INTO root.sg.d1(timestamp,s4) values(3, 3.33)
INSERT INTO root.sg.d1(timestamp,s5) values(0, false)
INSERT INTO root.sg.d1(timestamp,s5) values(1, false)
INSERT INTO root.sg.d1(timestamp,s5) values(2, true)
INSERT INTO root.sg.d1(timestamp,s5) values(3, true)
INSERT INTO root.sg.d1(timestamp,s6) values(0, "10000")
INSERT INTO root.sg.d1(timestamp,s6) values(1, "3")
INSERT INTO root.sg.d1(timestamp,s6) values(2, "TRue")
INSERT INTO root.sg.d1(timestamp,s6) values(3, "faLse")
flush
create DATABASE root.sg1
create timeseries root.sg1.d1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
create timeseries root.sg1.d1.s2 WITH DATATYPE=INT64, ENCODING=PLAIN
create timeseries root.sg1.d1.s3 WITH DATATYPE=FLOAT, ENCODING=PLAIN
create timeseries root.sg1.d1.s4 WITH DATATYPE=DOUBLE, ENCODING=PLAIN
create timeseries root.sg1.d1.s5 WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
create timeseries root.sg1.d1.s6 WITH DATATYPE=TEXT, ENCODING=PLAIN
INSERT INTO root.sg1.d1(timestamp,s2) values(1, 2147483648)
INSERT INTO root.sg1.d1(timestamp,s3) values(1, 2147483648.0)
INSERT INTO root.sg1.d1(timestamp,s3) values(2, 2e38)
INSERT INTO root.sg1.d1(timestamp,s4) values(1, 4e50)
INSERT INTO root.sg1.d1(timestamp,s6) values(1, "test")
INSERT INTO root.sg1.d1(timestamp,s6) values(2, "1.1")
INSERT INTO root.sg1.d1(timestamp,s6) values(3, "4e60")
INSERT INTO root.sg1.d1(timestamp,s6) values(4, "4e60000")
create function constvalue as 'org.apache.iotdb.db.query.udf.example.ConstValue'
select CAST(s1 AS INT32) from root.sg.d1
select CAST(s1 AS INT64) from root.sg.d1
select CAST(s1 AS FLOAT) from root.sg.d1
select CAST(s1 AS DOUBLE) from root.sg.d1
select CAST(s1 AS BOOLEAN) from root.sg.d1
select CAST(s1 AS TEXT) from root.sg.d1
select CAST(s2 AS INT32) from root.sg.d1
select CAST(s2 AS INT64) from root.sg.d1
select CAST(s2 AS FLOAT) from root.sg.d1
select CAST(s2 AS DOUBLE) from root.sg.d1
select CAST(s2 AS BOOLEAN) from root.sg.d1
select CAST(s2 AS TEXT) from root.sg.d1
select CAST(s3 AS INT32) from root.sg.d1
select CAST(s3 AS INT64) from root.sg.d1
select CAST(s3 AS FLOAT) from root.sg.d1
select CAST(s3 AS DOUBLE) from root.sg.d1
select CAST(s3 AS BOOLEAN) from root.sg.d1
select CAST(s3 AS TEXT) from root.sg.d1
select CAST(s4 AS INT32) from root.sg.d1
select CAST(s4 AS INT64) from root.sg.d1
select CAST(s4 AS FLOAT) from root.sg.d1
select CAST(s4 AS DOUBLE) from root.sg.d1
select CAST(s4 AS BOOLEAN) from root.sg.d1
select CAST(s4 AS TEXT) from root.sg.d1
select CAST(s5 AS INT32) from root.sg.d1
select CAST(s5 AS INT64) from root.sg.d1
select CAST(s5 AS FLOAT) from root.sg.d1
select CAST(s5 AS DOUBLE) from root.sg.d1
select CAST(s5 AS BOOLEAN) from root.sg.d1
select CAST(s5 AS TEXT) from root.sg.d1
select CAST(s6 AS INT32) from root.sg.d1 where time < 2
select CAST(s6 AS INT64) from root.sg.d1 where time < 2
select CAST(s6 AS FLOAT) from root.sg.d1 where time < 2
select CAST(s6 AS DOUBLE) from root.sg.d1 where time < 2
select CAST(s6 AS BOOLEAN) from root.sg.d1 where time >= 2
select CAST(s6 AS TEXT) from root.sg.d1
select constvalue(s1),CAST(s1 AS INT32) from root.sg.d1
select constvalue(s1),CAST(s1 AS INT64) from root.sg.d1
select constvalue(s1),CAST(s1 AS FLOAT) from root.sg.d1
select constvalue(s1),CAST(s1 AS DOUBLE) from root.sg.d1
select constvalue(s1),CAST(s1 AS BOOLEAN) from root.sg.d1
select constvalue(s1),CAST(s1 AS TEXT) from root.sg.d1
select constvalue(s2),CAST(s2 AS INT32) from root.sg.d1
select constvalue(s2),CAST(s2 AS INT64) from root.sg.d1
select constvalue(s2),CAST(s2 AS FLOAT) from root.sg.d1
select constvalue(s2),CAST(s2 AS DOUBLE) from root.sg.d1
select constvalue(s2),CAST(s2 AS BOOLEAN) from root.sg.d1
select constvalue(s2),CAST(s2 AS TEXT) from root.sg.d1
select constvalue(s3),CAST(s3 AS INT32) from root.sg.d1
select constvalue(s3),CAST(s3 AS INT64) from root.sg.d1
select constvalue(s3),CAST(s3 AS FLOAT) from root.sg.d1
select constvalue(s3),CAST(s3 AS DOUBLE) from root.sg.d1
select constvalue(s3),CAST(s3 AS BOOLEAN) from root.sg.d1
select constvalue(s3),CAST(s3 AS TEXT) from root.sg.d1
select constvalue(s4),CAST(s4 AS INT32) from root.sg.d1
select constvalue(s4),CAST(s4 AS INT64) from root.sg.d1
select constvalue(s4),CAST(s4 AS FLOAT) from root.sg.d1
select constvalue(s4),CAST(s4 AS DOUBLE) from root.sg.d1
select constvalue(s4),CAST(s4 AS BOOLEAN) from root.sg.d1
select constvalue(s4),CAST(s4 AS TEXT) from root.sg.d1
select constvalue(s5),CAST(s5 AS INT32) from root.sg.d1
select constvalue(s5),CAST(s5 AS INT64) from root.sg.d1
select constvalue(s5),CAST(s5 AS FLOAT) from root.sg.d1
select constvalue(s5),CAST(s5 AS DOUBLE) from root.sg.d1
select constvalue(s5),CAST(s5 AS BOOLEAN) from root.sg.d1
select constvalue(s5),CAST(s5 AS TEXT) from root.sg.d1
select constvalue(s6),CAST(s6 AS INT32) from root.sg.d1 where time < 2
select constvalue(s6),CAST(s6 AS INT64) from root.sg.d1 where time < 2
select constvalue(s6),CAST(s6 AS FLOAT) from root.sg.d1 where time < 2
select constvalue(s6),CAST(s6 AS DOUBLE) from root.sg.d1 where time < 2
select constvalue(s6),CAST(s6 AS BOOLEAN) from root.sg.d1 where time >= 2
select constvalue(s6),CAST(s6 AS TEXT) from root.sg.d1
select CAST(s2 AS INT32) from root.sg1.d1
select CAST(s3 AS INT32) from root.sg1.d1
select CAST(s3 AS INT64) from root.sg1.d1
select CAST(s4 AS INT32) from root.sg1.d1
select CAST(s4 AS INT64) from root.sg1.d1
select CAST(s4 AS Float) from root.sg1.d1
select CAST(s6 AS INT32) from root.sg1.d1 where time = 1
select CAST(s6 AS INT32) from root.sg1.d1 where time = 2
select CAST(s6 AS INT64) from root.sg1.d1 where time = 1
select CAST(s6 AS INT64) from root.sg1.d1 where time = 2
select CAST(s6 AS FLOAT) from root.sg1.d1 where time=3
select CAST(s6 AS FLOAT) from root.sg1.d1 where time=1
select CAST(s6 AS DOUBLE) from root.sg1.d1 where time = 1
select CAST(s6 AS DOUBLE) from root.sg1.d1 where time = 4
select CAST(s6 AS BOOLEAN) from root.sg1.d1 where time = 1
