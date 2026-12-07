CREATE DATABASE test
USE test
CREATE TABLE sg(device STRING TAG, s1 INT32 FIELD, s2 INT64 FIELD, s3 DOUBLE FIELD)
insert into sg(time, device, s1, s2, s3) values (1, 'd1', 1, 2, 3.0)
USE test
