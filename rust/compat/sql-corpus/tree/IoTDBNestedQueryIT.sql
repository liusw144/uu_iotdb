CREATE DATABASE root.vehicle
CREATE TIMESERIES root.vehicle.d1.s1 with datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d1.s2 with datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d1.s3 with datatype=TEXT,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d1.s4 with datatype=STRING,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d1.s5 with datatype=DATE,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d1.s6 with datatype=TIMESTAMP,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d2.s1 with datatype=FLOAT,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d2.s2 with datatype=DOUBLE,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d2.empty with datatype=DOUBLE,encoding=PLAIN
insert into root.vehicle.d1(timestamp,s5) values(1,'2024-01-01')
insert into root.vehicle.d1(timestamp,s5) values(2,'2024-01-02')
insert into root.vehicle.d1(timestamp,s5) values(3,'2024-01-03')
create function adder as 'org.apache.iotdb.db.query.udf.example.Adder'
create function time_window_counter as 'org.apache.iotdb.db.query.udf.example.Counter'
create function size_window_counter as 'org.apache.iotdb.db.query.udf.example.Counter'
select d1.s1, d2.s2, d1.s1 + d1.s2 - (d2.s1 + d2.s2), d1.s2 * (d2.s1 / d1.s1), d1.s2 + d1.s2 * d2.s1 - d2.s1, d1.s1 - (d1.s1 - (-d1.s1)), (-d2.s1) * (-d2.s2) / (-d1.s2) from root.vehicle
select s1, s2, sin(sin(s1) * sin(s2) + cos(s1) * cos(s1)) + sin(sin(s1 - s1 + s2) * sin(s2) + cos(s1) * cos(s1)), asin(sin(asin(sin(s1 - s2 / (-s1))))) from root.vehicle.d2
select bottom_k(top_k(top_k(s1 + s1 / s1 - s2 / s1, 'k'='100'), 'k'='1'), 'k'='1'), top_k(top_k(s1 + s1 / s1 - s2 / s1, 'k'='100'), 'k'='1'), top_k(s1 + s1 / s1 - s2 / s1, 'k'='1'), top_k(s1, 'k'='1'), top_k(s2, 'k'='1') from root.vehicle.d2
select adder(d1.s1, d1.s2), -adder(d2.s1, d2.s2), adder(adder(d1.s1, d1.s2), -adder(d2.s1, d2.s2)), adder(adder(d1.s1, d1.s2), adder(d2.s1, d2.s2)), adder(d1.s1, d1.s2) - adder(d1.s1, d1.s2) + adder(adder(d1.s1, d1.s2), -adder(d2.s1, d2.s2)) from root.vehicle
SELECT first_value(abs(s1)) FROM root.vehicle.d1
SELECT 1 + s1 FROM root.vehicle.d1
SELECT (1 + 4) * 2 / 10 + s1 FROM root.vehicle.d1
SELECT 1 + s1, 1 + s1 FROM root.vehicle.d1
SELECT s1, s1 + 1, 1 + s1, s1 * 2, 2 * s1 FROM root.vehicle.d1
SELECT s1, s1 + 1 + 2, (s1 + 1) + 2, s1 + (1 + 2), s1 * 2 * 3, s1 * (2 * 3), (s1 * 2) * 3 FROM root.vehicle.d1
SELECT s1, (s1 + 1) * 2, s1 * 2 + 1 * 2, (s1 + 1) / 2, s1 / 2 + 1 / 2 FROM root.vehicle.d1
SELECT 1 + s1 * 2 + 1, (1 + s1) * 2 + 1, (1 + s1) * (2 + 1) FROM root.vehicle.d1
SELECT 1 - s1 / 2 + 1, (1 - s1) / 2 + 1, (1 - s1) / (2 + 1) FROM root.vehicle.d1
SELECT s1 FROM root.vehicle.d1 WHERE s3 LIKE '_' && s3 not REGEXP '[0-9]' && s3 IN ('4', '2', '3')
SELECT s1 FROM root.vehicle.d1 WHERE s4 LIKE '_' && s4 REGEXP '[0-9]' && s4 IN ('4', '2', '3')
SELECT s1 FROM root.vehicle.d1 WHERE s5 IN ('2024-01-01', '2024-01-02', '2024-01-03')
SELECT s1 FROM root.vehicle.d1 WHERE s6 IN (1, 2, 3)
SELECT s1, time, time, -(-time), time + 1 - 1, time + s1 - s1, time + 1 - 1 FROM root.vehicle.d1
SELECT time, 2 * time FROM root.vehicle.d1
