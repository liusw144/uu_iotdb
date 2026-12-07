CREATE DATABASE root.vehicle
CREATE TIMESERIES root.vehicle.d1.s1 WITH datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d1.s2 WITH datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d2.s1 WITH datatype=DOUBLE,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d2.s2 WITH datatype=DOUBLE,encoding=PLAIN
CREATE FUNCTION two_sum AS 'org.apache.iotdb.db.query.udf.example.TwoSum'
CREATE FUNCTION two_sum_block AS 'org.apache.iotdb.db.query.udf.example.TwoSumBlock'
select two_sum_block(d1.s1, d1.s2), two_sum_block(d2.s1, d2.s2) from root.vehicle
select two_sum(d1.s1, d1.s2), two_sum(d2.s1, d2.s2) from root.vehicle
CREATE FUNCTION two_sum AS 'org.apache.iotdb.db.query.udf.example.TwoSum' USING URI 'https://alioss.timecho.com/upload/library-udf.jar'
