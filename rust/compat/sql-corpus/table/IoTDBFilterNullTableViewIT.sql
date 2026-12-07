CREATE DATABASE root.testNullFilter
CREATE TIMESERIES root.testNullFilter.d1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.testNullFilter.d1.s2 WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.testNullFilter.d1.s3 WITH DATATYPE=DOUBLE, ENCODING=PLAIN
INSERT INTO root.testNullFilter.d1(timestamp,s2,s3) values(1, false, 11.1)
INSERT INTO root.testNullFilter.d1(timestamp,s1,s2) values(2, 22, true)
INSERT INTO root.testNullFilter.d1(timestamp,s1,s3) values(3, 23, 33.3)
CREATE DATABASE test
USE test
CREATE VIEW testNullFilter(device STRING TAG, s1 INT32 FIELD, s2 BOOLEAN FIELD, s3 DOUBLE FIELD) as root.testNullFilter.**
USE test
select * from testNullFilter where s1 is null
select * from testNullFilter where s1 is not null
