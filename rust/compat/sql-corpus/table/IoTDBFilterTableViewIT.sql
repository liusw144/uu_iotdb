CREATE DATABASE root.vehicle
create TIMESERIES root.vehicle.testNaN.d1.n1 with datatype=DOUBLE,encoding=PLAIN
create TIMESERIES root.vehicle.testNaN.d1.n2 with datatype=DOUBLE,encoding=PLAIN
create TIMESERIES root.vehicle.testTimeSeries.d1.s1 with datatype=BOOLEAN,encoding=PLAIN
create TIMESERIES root.vehicle.testTimeSeries.d1.s2 with datatype=BOOLEAN,encoding=PLAIN
create TIMESERIES root.vehicle.testUDTF.d1.s1 with datatype=TEXT,encoding=PLAIN
create TIMESERIES root.vehicle.testUDTF.d1.s2 with datatype=DOUBLE,encoding=PLAIN
insert into root.sg1.d1(time, s1, s2) aligned values (1,1, "1"), (2,2,"2")
insert into root.vehicle.testUDTF.d1(time, s1, s2) values (1,"ss",0), (2,"d",3)
CREATE DATABASE test
USE test
CREATE VIEW testNaN(device STRING TAG, n1 DOUBLE FIELD, n2 DOUBLE FIELD) as root.vehicle.testNaN.**
CREATE VIEW testTimeSeries(device STRING TAG, s1 BOOLEAN FIELD, s2 BOOLEAN FIELD) as root.vehicle.testTimeSeries.**
CREATE VIEW testUDTF(device STRING TAG, s1 TEXT FIELD, s2 DOUBLE FIELD) as root.vehicle.testUDTF.**
CREATE VIEW sg1(device STRING TAG, s1 DOUBLE FIELD, s2 TEXT FIELD) as root.sg1.**
select s1, s2 from testTimeSeries Where s2
select s1, s2 from testTimeSeries Where s1 and s2
select s1, s2 from testTimeSeries Where s1 or s2
select s1, s2 from testTimeSeries Where s1 or false
select n1 from testNaN where n1/n2 > 0
USE test
USE test
select s2 from sg1 where s1 = 1 and s2 >= '1' and s2 <= '2'
select s1 from sg1 where s1 != null
select s1 from sg1 where s1 <> null
select s1 from sg1 where s1 = null
select s1 + null from sg1
select s1 - null from sg1
