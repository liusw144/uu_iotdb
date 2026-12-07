CREATE DATABASE root.vehicle
CREATE TIMESERIES root.vehicle.d1.s1 with datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d1.s2 with datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.vehicle1.d1.s1 with datatype=INT32,encoding=PLAIN
insert into root.vehicle1.d1(timestamp, s1) values (1,2),(2,3),(7,8)
create function counter as 'org.apache.iotdb.db.query.udf.example.Counter'
create function accumulator as 'org.apache.iotdb.db.query.udf.example.Accumulator'
create function time_window_tester as 'org.apache.iotdb.db.query.udf.example.SlidingTimeWindowConstructionTester'
create function size_window_0 as 'org.apache.iotdb.db.query.udf.example.SlidingSizeWindowConstructorTester0'
create function size_window_1 as 'org.apache.iotdb.db.query.udf.example.SlidingSizeWindowConstructorTester1'
create function window_start_end as 'org.apache.iotdb.db.query.udf.example.WindowStartEnd'
SELECT accumulator(s1 + 1, 'access'='size', 'windowSize'='1000') FROM root.vehicle.d1
SELECT 1 + accumulator(s1 + 1, 'access'='size', 'windowSize'='1000') FROM root.vehicle.d1
SELECT accumulator(s1 + 1, 'access'='time', 'timeInterval'='1000', 'slidingStep'='1000', 'displayWindowBegin'='0', 'displayWindowEnd'='10000') FROM root.vehicle.d1
SELECT 1 + accumulator(s1 + 1, 'access'='time', 'timeInterval'='1000', 'slidingStep'='1000', 'displayWindowBegin'='0', 'displayWindowEnd'='10000') FROM root.vehicle.d1
