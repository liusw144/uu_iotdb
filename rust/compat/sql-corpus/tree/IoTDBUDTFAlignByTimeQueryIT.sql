CREATE DATABASE root.vehicle
CREATE TIMESERIES root.vehicle.d1.s1 with datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d1.s2 with datatype=INT64,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d2.s1 with datatype=FLOAT,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d2.s2 with datatype=DOUBLE,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d3.s1 with datatype=FLOAT,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d3.s2 with datatype=DOUBLE,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d4.s1 with datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d4.s2 with datatype=INT32,encoding=PLAIN
CREATE DATABASE root.sg1
CREATE ALIGNED TIMESERIES root.sg1(s1 INT32, s2 INT32)
create function udf as 'org.apache.iotdb.db.query.udf.example.Adder'
create function multiplier as 'org.apache.iotdb.db.query.udf.example.Multiplier'
create function max as 'org.apache.iotdb.db.query.udf.example.Max'
create function terminate as 'org.apache.iotdb.db.query.udf.example.TerminateTester'
create function validate as 'org.apache.iotdb.db.query.udf.example.ValidateTester'
select sum_sec(s1, 'interval'=3) from root.udf.d1
select sum_sec(s1, 'max_interval'=1, 'standard'=udf) from root.udf.d1
select udf(d1.s2, d1.s1), udf(d1.s1, d1.s2), d1.s1, d1.s2, udf(d1.s1, d1.s2), udf(d1.s2, d1.s1), d1.s1, d1.s2 from root.vehicle
select udf(*, *) from root.vehicle.d1
select *, udf(*, *), *, udf(*, *), * from root.vehicle.d1
select multiplier(s2, 'a'='2', 'b'='5') from root.vehicle.d1
select max(s1), max(s2) from root.vehicle.d4
select terminate(s1), terminate(s2) from root.vehicle.d4
select validate(s1, s2, 'k'='') from root.vehicle.d3
select validate(s1, s2, s1, 'k'=''), * from root.vehicle.d1
select validate(s1, s2), * from root.vehicle.d1
select max(s100), udf(*, s100), udf(*, s100), udf(s100, s100) from root.vehicle.d4
SELECT udf(s1, 1) FROM root.vehicle.d2
SELECT udf(s1, (1 + 4) * 2 / 10) FROM root.vehicle.d2
SELECT udf(s1 + 1, 0) FROM root.vehicle.d2
