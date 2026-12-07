CREATE DATABASE root.test
CREATE TIMESERIES root.test.sg1.s1 WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.test.sg1.s2 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.test.sg1.s3 WITH DATATYPE=DOUBLE, ENCODING=PLAIN
CREATE TIMESERIES root.test.sg1.s4 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.test.sg2.s1 WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.test.sg2.s2 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.test.sg2.s3 WITH DATATYPE=DOUBLE, ENCODING=PLAIN
CREATE TIMESERIES root.test.sg2.s4 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE ALIGNED TIMESERIES root.test.sg3(s5 INT32, s6 BOOLEAN, s7 DOUBLE, s8 INT32)
CREATE TIMESERIES root.test.sg5.s1 WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.test.sg5.s9 WITH DATATYPE=INT32, ENCODING=PLAIN
INSERT INTO root.test.sg1(timestamp,s1,s2, s3, s4) values(1, true, 1, 1.0, 1)
INSERT INTO root.test.sg2(timestamp,s1,s2, s3, s4) values(1, false, 1, 1.0, 1)
INSERT INTO root.test.sg1(timestamp, s2) values(2, 2)
INSERT INTO root.test.sg1(timestamp, s3) values(2, 2.0)
INSERT INTO root.test.sg1(timestamp, s4) values(2, 2)
INSERT INTO root.test.sg2(timestamp,s1,s2, s3, s4) values(2, true, 2, 2.0, 2)
flush
INSERT INTO root.test.sg1(timestamp, s1) values(3, false)
INSERT INTO root.test.sg1(timestamp, s2) values(5, 5)
INSERT INTO root.test.sg1(timestamp, s3) values(5, 5.0)
INSERT INTO root.test.sg1(timestamp, s4) values(5, 5)
INSERT INTO root.test.sg2(timestamp, s2) values(5, 5)
INSERT INTO root.test.sg2(timestamp, s3) values(5, 5.0)
INSERT INTO root.test.sg2(timestamp, s4) values(5, 5)
flush
INSERT INTO root.test.sg1(timestamp,s1,s2, s3, s4) values(6, true, 6, 6.0, 6)
INSERT INTO root.test.sg2(timestamp,s1,s2, s3, s4) values(6, true, 6, 6.0, 6)
INSERT INTO root.test.sg1(timestamp, s1) values(7, true)
INSERT INTO root.test.sg1(timestamp, s3) values(7, 7.0)
INSERT INTO root.test.sg2(timestamp,s1,s2, s3) values(7, true, 7, 7.0)
flush
INSERT INTO root.test.sg1(timestamp, s1) values(8, true)
INSERT INTO root.test.sg1(timestamp, s2) values(8, 8)
INSERT INTO root.test.sg1(timestamp, s3) values(8, 8.0)
INSERT INTO root.test.sg2(timestamp, s3) values(8, 8.0)
INSERT INTO root.test.sg1(timestamp,s1,s2, s3, s4) values(9, false, 9, 9.0, 9)
INSERT INTO root.test.sg2(timestamp, s1) values(9, true)
flush
INSERT INTO root.test.sg2(timestamp, s2) values(9, 9)
INSERT INTO root.test.sg2(timestamp, s4) values(9, 9)
INSERT INTO root.test.sg1(timestamp,s1,s2, s3, s4) values(10, true, 10, 10.0, 10)
INSERT INTO root.test.sg2(timestamp,s1,s2, s3, s4) values(10, true, 10, 10.0, 10)
flush
INSERT INTO root.test.sg3(time, s5, s6, s7, s8) aligned values(1, 1, true, 1.0, 1)
INSERT INTO root.test.sg3(time, s6, s7, s8) aligned values(2, false, 2.0, 2)
INSERT INTO root.test.sg3(time, s5, s7, s8) aligned values(3, 3, 3.0, 3)
INSERT INTO root.test.sg3(time, s5) aligned values(5, 5)
INSERT INTO root.test.sg3(time, s5, s8) aligned values(6, 6, 6)
INSERT INTO root.test.sg3(time, s6) aligned values(7, true)
INSERT INTO root.test.sg3(time, s5, s7) aligned values(8, 8, 8.0)
INSERT INTO root.test.sg3(time, s5, s7, s8) aligned values(9, 9, 9.0, 9)
INSERT INTO root.test.sg3(time, s7, s8) aligned values(10, 10.0, 10)
INSERT INTO root.test.sg5(timestamp, s1, s9) values(1, true, 1)
flush
select * from root.test.sg1 where s2 is not null && s3 is not null
select * from root.test.sg1 where s1 is not null
select * from root.test.sg1 where * is not null
select * from root.test.sg1 where s1 is not null && s2 is not null && s3 is not null && s4 is not null
select * from root.test.sg1 where s1 = false && s2 is not null && s3 is not null
select * from root.test.sg1 where s2 = 1 && s1 is not null
select * from root.test.sg1 where s2 = 2 && s1 is not null
select * from root.test.sg1 where s1 = true && * is not null
select * from root.test.sg1 where s1 = true && s1 is not null && s2 is not null && s3 is not null && s4 is not null
select s1, sin(s2), cos(s2), tan(s2) from root.test.sg1 where sin(s2) is not null && s1 is not null
select s1, sin(s2) + cos(s2), cos(sin(s2 + s4) + s2) from root.test.sg1 where sin(s2) + cos(s2) is not null && cos(sin(s2 + s4) + s2) is not null
select s1, cos(sin(s2 + s4) + s2) from root.test.sg1 where cos(sin(s2 + s4) + s2) is not null
select s1, sin(s2) + cos(s2), cos(sin(s2 + s4) + s2) from root.test.sg1 where s1 is not null && sin(s2) + cos(s2) is not null && cos(sin(s2 + s4) + s2) is not null
select avg(sg1.s2), avg(sg2.s2) from root.test group by level = 1 without null any(avg(sg1.s2), avg(sg2.s2))
select s2, s3 from root.test.** without null any(root.test.sg1.s2, root.test.sg2.s3)
select s2, s3 from root.test.sg1, root.test.sg2 without null any(root.test.sg1.s2)
select s2, s3 from root.test.sg1, root.test.sg2 without null any(root.test.sg1.s2, s3)
select s2, s3 from root.test.sg1, root.test.sg2 without null any(root.test.*.s2)
select s1, s2, s3, s4 from root.test.sg1 where s1 is not null && usage is null
select s1,s2,s9 from root.test.sg1,root.test.sg5 without null any(s2) align by device
select sg1.s1, sg1.s2, sg2.s3, sg3.* from root.test where sg3.* is not null && sg1.s2 is not null
select sg1.s1, sg1.s2, sg2.s3, sg3.* from root.test where sg3.* is not null
select sg1.s1, sg1.s2, sg2.s3, sg3.* from root.test where sg3.s5 is not null && sg3.s6 is not null
select sg1.s1, sg1.s2, sg2.s3, sg3.* from root.test where sg3.s5 is not null && sg3.s6 is not null && sg2.s3 is not null
select sg1.s1, sg1.s2, sg2.s3, sg3.* from root.test where sg1.s1 is not null && sg1.s2 is not null && sg2.s3 is not null && sg3.* is not null
