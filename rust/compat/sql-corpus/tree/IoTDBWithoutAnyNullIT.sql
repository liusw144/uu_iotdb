CREATE DATABASE root.test
CREATE TIMESERIES root.test.d1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.test.d1.s2 WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.test.d1.s3 WITH DATATYPE=DOUBLE, ENCODING=PLAIN
INSERT INTO root.test.d1(timestamp,s1,s2,s3) values(1, 21, false, 11.1)
INSERT INTO root.test.d1(timestamp,s1,s2) values(2, 22, true)
INSERT INTO root.test.d1(timestamp,s1,s2,s3) values(3, 23, false, 33.3)
INSERT INTO root.test.d1(timestamp,s1,s3) values(4, 24, 44.4)
INSERT INTO root.test.d1(timestamp,s2,s3) values(5, true, 55.5)
INSERT INTO root.test.d1(timestamp,s1) values(6, 26)
INSERT INTO root.test.d1(timestamp,s2) values(7, false)
INSERT INTO root.test.d1(timestamp,s3) values(8, 88.8)
INSERT INTO root.test.d1(timestamp,s1,s2,s3) values(9, 29, true, 99.9)
flush
INSERT INTO root.test.d1(timestamp,s1,s2,s3) values(10, 20, true, 10.0)
INSERT INTO root.test.d1(timestamp,s1,s2,s3) values(11, 21, false, 11.1)
INSERT INTO root.test.d1(timestamp,s1,s2) values(12, 22, true)
INSERT INTO root.test.d1(timestamp,s1,s2,s3) values(13, 23, false, 33.3)
INSERT INTO root.test.d1(timestamp,s1,s3) values(14, 24, 44.4)
INSERT INTO root.test.d1(timestamp,s2,s3) values(15, true, 55.5)
INSERT INTO root.test.d1(timestamp,s1) values(16, 26)
INSERT INTO root.test.d1(timestamp,s2) values(17, false)
INSERT INTO root.test.d1(timestamp,s3) values(18, 88.8)
INSERT INTO root.test.d1(timestamp,s1,s2,s3) values(19, 29, true, 99.9)
select * from root.test.d1 where s1 is not null && s2 is not null && s3 is not null
select * from root.test.d1 WHERE time >= 10 && s1 is not null && s2 is not null && s3 is not null
select * from root.test.d1 where s1 is not null && s2 is not null && s3 is not null limit 5 offset 1
select * from root.test.d1 where s2 = true && s1 is not null && s2 is not null && s3 is not null
