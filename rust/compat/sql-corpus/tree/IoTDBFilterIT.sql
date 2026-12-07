CREATE DATABASE root.vehicle
create TIMESERIES root.vehicle.testNaN.d1 with datatype=DOUBLE,encoding=PLAIN
create TIMESERIES root.vehicle.testNaN.d2 with datatype=DOUBLE,encoding=PLAIN
create TIMESERIES root.vehicle.testTimeSeries.s1 with datatype=BOOLEAN,encoding=PLAIN
create TIMESERIES root.vehicle.testTimeSeries.s2 with datatype=BOOLEAN,encoding=PLAIN
create TIMESERIES root.vehicle.testUDTF.s1 with datatype=TEXT,encoding=PLAIN
create TIMESERIES root.vehicle.testUDTF.s2 with datatype=DOUBLE,encoding=PLAIN
insert into root.sg1.d1(time, s1, s2) aligned values (1,1, "1"), (2,2,"2")
insert into root.vehicle.testUDTF(time, s1, s2) values (1,"ss",0), (2,"d",3)
select s1, s2 from root.vehicle.testTimeSeries Where s2
select s1, s2 from root.vehicle.testTimeSeries Where s1 && s2
select s1, s2 from root.vehicle.testTimeSeries Where s1 || s2
select s1, s2 from root.vehicle.testTimeSeries Where s1 || false
select d1 from root.vehicle.testNaN where d1/d2 > 0
select s2 from root.sg1.d1 where s1 = 1 and s2 >= "1" and s2 <= "2"
select s1 from root.sg1.d1 where s1
select s1 from root.sg1.d1 where s1 align by device
select s1 from root.vehicle.testUDTF where STRING_CONTAINS(s1, 's'='s')
select s1 from root.vehicle.testUDTF where sin(s2) = 0
select s1 from root.vehicle.testUDTF where sin(s2)
select count(*) from root.** where time >= 0 and time < 0
