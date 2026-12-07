CREATE TIMESERIES root.sg1.d1.s1 TEXT
SELECT s1 FROM root.sg1.d1
DELETE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d1.s1 TEXT
SELECT s1 FROM root.sg1.d1
DELETE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d1.s1 TEXT
INSERT INTO root.sg1.d1(time, s1) values (1, string)
INSERT INTO root.sg1.d1(time, s1) values (1, `string`)
DELETE DATABASE root.sg1
LOAD path
CREATE USER test1 'test123456789'
CREATE USER test1 test123456789
CREATE USER test "test123456789"
CREATE USER test `test123456789`
DROP USER test1
DROP USER test
create function udf as 'org.apache.iotdb.db.query.udf.example.Adder'
show functions
drop function udf
create function udf as org.apache.iotdb.db.query.udf.example.Adder
create function udf as `org.apache.iotdb.db.query.udf.example.Adder`
drop function udf
CREATE TIMESERIES root.vehicle.d1.s1 FLOAT
INSERT INTO root.vehicle.d1(time,s1) values (1,2.0),(2,3.0)
select bottom_k(s1,'k' = '1') from root.vehicle.d1
select bottom_k(s1,``k` = 1) from root.vehicle.d1
DELETE DATABASE root.vehicle
create timeseries root.vehicle.d1.s1 with datatype=INT64, encoding=PLAIN, compression=SNAPPY
create timeseries root.vehicle.d1.s2 with datatype=INT64, encoding=PLAIN, compression=SNAPPY, max_point_number = 5
create timeseries root.vehicle.d1.s3 with datatype=INT64, encoding=PLAIN, compression=SNAPPY, 'max_point_number' = '5'
create timeseries root.vehicle.d1.s4 with datatype=INT64, encoding=PLAIN, compression=SNAPPY, max_point_number = '5'
create timeseries root.vehicle.d1.s5 with datatype=INT64, encoding=PLAIN, compression=SNAPPY, `max_point_number` = 5
create timeseries root.vehicle.d1.s6 with datatype=INT64, encoding=PLAIN, compression=SNAPPY, `max_point_number` = `5`
show timeseries root.vehicle.**
DELETE DATABASE root.vehicle
create timeseries root.vehicle.d1.s1 with datatype=INT64, encoding=PLAIN, compression=SNAPPY tags(tag1=v1)
create timeseries root.vehicle.d1.s2 with datatype=INT64, encoding=PLAIN, compression=SNAPPY tags(`tag1`=v1)
create timeseries root.vehicle.d1.s3 with datatype=INT64, encoding=PLAIN, compression=SNAPPY tags('tag1'=v1)
create timeseries root.vehicle.d1.s4 with datatype=INT64, encoding=PLAIN, compression=SNAPPY tags("tag1"=v1)
create timeseries root.vehicle.d1.s5 with datatype=INT64, encoding=PLAIN, compression=SNAPPY tags(tag1=`v1`)
create timeseries root.vehicle.d1.s6 with datatype=INT64, encoding=PLAIN, compression=SNAPPY tags(tag1='v1')
create timeseries root.vehicle.d1.s7 with datatype=INT64, encoding=PLAIN, compression=SNAPPY tags(tag1="v1")
create timeseries root.vehicle.d1.s8 with datatype=INT64, encoding=PLAIN, compression=SNAPPY tags(tag1=v1)
show timeseries root.vehicle.**
DELETE DATABASE root.vehicle
create timeseries root.vehicle.d1.s1 with datatype=INT64, encoding=PLAIN, compression=SNAPPY attributes('attr1'='v1', 'attr2'='v2')
create timeseries root.vehicle.d1.s2 with datatype=INT64, encoding=PLAIN, compression=SNAPPY attributes(attr1=v1, attr2=v2)
create timeseries root.vehicle.d1.s3 with datatype=INT64, encoding=PLAIN, compression=SNAPPY attributes(`attr1`=`v1`, `attr2`=v2)
create timeseries root.vehicle.d1.s4 with datatype=INT64, encoding=PLAIN, compression=SNAPPY attributes('attr1'=v1, attr2=v2)
show timeseries root.vehicle.**
DELETE DATABASE root.vehicle
create timeseries root.sg.a with datatype=INT64, encoding=PLAIN, compression=SNAPPY
insert into root.sg(time, a) values (1,1)
select a as test.b from root.sg
DELETE DATABASE root.sg
create timeseries root.sg.a with datatype=INT64, encoding=PLAIN, compression=SNAPPY
show timeseries
ALTER timeseries root.sg.a UPSERT alias = test.a
DELETE DATABASE root.sg
