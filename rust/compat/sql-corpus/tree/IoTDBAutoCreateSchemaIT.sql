CREATE TIMESERIES root.sg0.d1.s2 WITH DATATYPE=INT32,ENCODING=RLE
INSERT INTO root.sg0.d1(timestamp,s2) values(1,123)
CREATE DATABASE root.sg0
INSERT INTO root.sg0.d1(timestamp,s2) values(1,123.123)
INSERT INTO root.sg0.d1(timestamp,s3) values(1,"abc")
INSERT INTO root.sg0.d1(timestamp,s2) values(1,"abc")
INSERT INTO root.sg0.d2(timestamp,s3) values(1,123.123)
INSERT INTO root.sg0.d2(timestamp,s4) values(1,123456)
SHOW TIMESERIES
show timeseries
show databases
INSERT INTO root.sg0.d3(timestamp,s1) values(1,null)
INSERT INTO root.sg0.d3(timestamp,s1,s2) values(1,null,2)
INSERT INTO root.sg0.d1(time,s1,s2,s3,s4,s5,s6) values(1,true,1,now(),X'cafe',"string","2024-01-01")
show timeseries
