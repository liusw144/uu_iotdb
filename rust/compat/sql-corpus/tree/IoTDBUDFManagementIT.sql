create function udf as 'org.apache.iotdb.db.query.udf.example.Adder'
select udf(*, *) from root.vehicle
show functions
create function udf as 'org.apache.iotdb.db.query.udf.example.Adder'
select udf(*, *) from root.vehicle
show functions
drop function udf
create function udf as 'org.apache.iotdb.db.query.udf.example.Adder'
select udf(*, *) from root.vehicle
show functions
select udf(*, *) from root.vehicle
create function udf as 'org.apache.iotdb.db.query.udf.example.Adder'
drop function udf
select udf(*, *) from root.vehicle
create function aVg as 'org.apache.iotdb.db.query.udf.example.Adder'
create function MAX_VALUE as 'org.apache.iotdb.db.query.udf.example.Adder'
create function udf as 'org.apache.iotdb.db.query.udf.example.Adder'
create function udf as 'org.apache.iotdb.db.query.udf.example.Adder'
create function udf as 'org.apache.iotdb.db.query.udf.example.Adder'
create function udf as 'org.apache.iotdb.db.query.udf.example.Adder'
show functions
create function udf as 'org.apache.iotdb.db.query.udf.example.Adder'
drop function udf
drop function udf
drop function udf
drop function abs
INSERT INTO root.vehicle.d1(time, s1) VALUES(1, -10.0)
SELECT ABS(s1) FROM root.vehicle.d1
drop function sin
create function sin as 'org.apache.iotdb.db.query.udf.example.Adder'
create function adder as 'org.apache.iotdb.db.query.udf.example.Adder'
select adder(*, *) from root.vehicle
create function udf as 'org.apache.iotdb.db.query.udf.example.Adder'
show functions
