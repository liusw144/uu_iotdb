CREATE DATABASE test
USE test
CREATE TABLE testNullFilter(device STRING TAG, s1 INT32 FIELD, s2 BOOLEAN FIELD, s3 DOUBLE FIELD)
INSERT INTO testNullFilter(time,device,s2,s3) values(1, 'd1', false, 11.1)
INSERT INTO testNullFilter(time,device,s1,s2) values(2, 'd1', 22, true)
INSERT INTO testNullFilter(time,device,s1,s3) values(3, 'd1', 23, 33.3)
USE test
select * from testNullFilter where s1 is null
select * from testNullFilter where s1 is not null
