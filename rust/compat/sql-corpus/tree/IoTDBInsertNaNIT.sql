CREATE DATABASE root.happy
CREATE DATABASE root.cycle
CREATE DATABASE root.vehicle.f0
CREATE DATABASE root.vehicle.d0
select * from root.vehicle.*
CREATE TIMESERIES root.happy.device1.sensor1.temperature WITH DATATYPE=DOUBLE, ENCODING=RLE
INSERT INTO root.happy.device1.sensor1(timestamp,temperature) values(7925, NaN)
select * from root.happy.device1.sensor1
show timeseries
