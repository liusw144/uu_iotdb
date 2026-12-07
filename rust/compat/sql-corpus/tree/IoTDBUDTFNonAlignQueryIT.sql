CREATE DATABASE root.vehicle
CREATE TIMESERIES root.vehicle.d1.s1 with datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d1.s2 with datatype=INT64,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d2.s1 with datatype=FLOAT,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d2.s2 with datatype=DOUBLE,encoding=PLAIN
create function udf as 'org.apache.iotdb.db.query.udf.example.Adder'
select udf(d1.s1, d1.s2), udf(d2.s1, d2.s2) from root.vehicle disable align
