CREATE DATABASE test
USE test
CREATE TABLE table1(device STRING TAG, region STRING TAG, temperature FLOAT FIELD, humidity DOUBLE FIELD)
CREATE TABLE table2(device STRING TAG, location STRING TAG, pressure FLOAT FIELD)
INSERT INTO table1(time,device,region,temperature,humidity) values(1,'d1','north',25.5,60.3)
INSERT INTO table1(time,device,region,temperature,humidity) values(2,'d1','north',26.1,59.8)
INSERT INTO table1(time,device,region,temperature,humidity) values(3,'d2','south',24.8,65.2)
INSERT INTO table2(time,device,location,pressure) values(1,'d1','room1',1013.25)
INSERT INTO table2(time,device,location,pressure) values(2,'d2','room2',1012.5)
FLUSH
