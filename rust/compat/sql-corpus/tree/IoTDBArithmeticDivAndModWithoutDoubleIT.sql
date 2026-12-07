CREATE DATABASE root.test
CREATE TIMESERIES root.test.sg1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
INSERT INTO root.test.sg1(time,s1) values(1752034015183000006, 10001)
flush
select time%10, time/10, s1%10, s1/10 from root.test.sg1
