CREATE DATABASE root.vehicle
CREATE TIMESERIES root.vehicle.d1.s3 with datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d1.s4 with datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d1.s5 with datatype=BOOLEAN,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d1.s6 with datatype=TEXT,encoding=PLAIN
create function window_start_end as 'org.apache.iotdb.db.query.udf.example.WindowStartEnd'
