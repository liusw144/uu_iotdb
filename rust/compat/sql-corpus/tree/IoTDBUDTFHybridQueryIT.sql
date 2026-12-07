CREATE DATABASE root.vehicle
CREATE TIMESERIES root.vehicle.d1.s1 with datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d1.s2 with datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d2.s1 with datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d2.s2 with datatype=INT32,encoding=PLAIN
create function counter as 'org.apache.iotdb.db.query.udf.example.Counter'
select avg(s1), sin(avg(s2)), avg(s1) + 1, -sum(s2), avg(s1) + sum(s2) from root.vehicle.d1
select sin(s1), s1 + 1, s3 from root.vehicle.d1 fill(3.14)
select s1 + 1, sin(s2) from root.vehicle.* align by device
select abs(m4(s1, "windowSize" = "1")) from root.vehicle.d1 where time <=2
