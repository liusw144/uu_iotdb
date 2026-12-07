create timeseries root.turbine1.d1.s1 with datatype=INT64, encoding=PLAIN, compression=SNAPPY
create timeseries root.turbine1.d1.s2 with datatype=INT64, encoding=PLAIN, compression=SNAPPY
INSERT INTO root.turbine1.d1(timestamp,s1,s2) VALUES(1,1,2)
SELECT s1 FROM root.turbine1.d1
DELETE timeseries root.turbine1.d1.s1
create timeseries root.turbine1.d1.s1 with datatype=DOUBLE, encoding=PLAIN, compression=SNAPPY
INSERT INTO root.turbine1.d1(timestamp,s1) VALUES(2,1.1)
FLUSH
SELECT s1 FROM root.turbine1.d1
create timeseries root.turbine1.d1.s1 with datatype=INT64, encoding=PLAIN, compression=SNAPPY
create timeseries root.turbine1.d1.s2 with datatype=INT64, encoding=PLAIN, compression=SNAPPY
INSERT INTO root.turbine1.d1(timestamp,s1,s2) VALUES(1,1,2)
SELECT s1 FROM root.turbine1.d1
DELETE timeseries root.turbine1.d1.s1
create timeseries root.turbine1.d1.s1 with datatype=INT64, encoding=PLAIN, compression=SNAPPY
INSERT INTO root.turbine1.d1(timestamp,s1) VALUES(2,5)
FLUSH
SELECT s1 FROM root.turbine1.d1
flush
delete from root.sg.d1.s1 where time >= 1 and time <= 2
delete from root.sg.d1.s1 where time >= 3 and time <= 4
select count(s1) from root.sg.d1 where time >= 3 and time <= 4
select count(s1), count(s2), count(s3), count(s4) from root.sg.d1
delete timeseries root.sg.d1.*
select * from root.sg.d1
show timeseries root.sg.d1.*
show devices root.sg.d1
insert into root.sg.d1 (c1, c2) values (1, 1)
delete timeSeries root.sg.d1.**
select c1, c2 from root.sg.d1
select count(s1) from root.sg.*
delete timeseries root.sg.*.s1
select s1 from root.sg.*
show timeseries root.sg.*.s1
select count(s2) from root.sg.*
select count(s1) from root.*.d1
delete timeseries root.*.d1.s1
select s1 from root.*.*
show timeseries root.*.*.s1
select count(s2) from root.*.*
delete timeseries root.sg1.d1.s2, root.sg2.**
select s2 from root.sg1.*
show timeseries root.sg2.*.s2
select count(s2) from root.*.*
select count(s1) from root.*.d1
delete timeseries root.*.d1.s1, root.*.d1.s2
select * from root.*.*
show timeseries root.*.*.*
CREATE DATABASE root.db
CREATE DEVICE TEMPLATE t1 (s1 INT64, s2 DOUBLE)
SET DEVICE TEMPLATE t1 to root.db
CREATE TIMESERIES USING DEVICE TEMPLATE ON root.db.d1
DELETE TIMESERIES root.db.**
DELETE TIMESERIES root.db.**
delete timeseries root.db.**
select count(s1) from root.*.d1
delete timeseries root.*.d1.s3
create timeseries root.turbine1.d1.s1 with datatype=INT64, encoding=PLAIN, compression=SNAPPY
create timeseries root.turbine1.d1.s2 with datatype=INT64, encoding=PLAIN, compression=SNAPPY
INSERT INTO root.turbine1.d1(timestamp,s1,s2) VALUES(1,1,2)
SELECT s1 FROM root.turbine1.d1
DROP timeseries root.turbine1.d1.s1
FLUSH
show timeseries root.turbine1.d1
