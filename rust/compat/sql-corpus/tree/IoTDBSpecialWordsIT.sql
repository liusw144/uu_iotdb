CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.deviceId.s1 WITH DATATYPE=INT32,ENCODING=PLAIN
INSERT INTO root.sg1.deviceId(time, s1) values(1, 1)
select s1 from root.sg1.deviceId
