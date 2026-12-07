CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
INSERT INTO root.sg1.d1(time,s1) values(1, 1)
INSERT INTO root.sg1.d1(time,s1) values(2, 2)
INSERT INTO root.sg1.d1(time,s1) values(3, 3)
INSERT INTO root.sg1.d1(time,s1) values(4, 4)
INSERT INTO root.sg1.d1(time,s1) values(8, 8)
INSERT INTO root.sg1.d1(time,s1) values(10, 10)
INSERT INTO root.sg1.d1(time,s1) values(11, 11)
INSERT INTO root.sg1.d1(time,s1) values(12, 12)
flush
INSERT INTO root.sg1.d1(time,s1) values(7, 7)
INSERT INTO root.sg1.d1(time,s1) values(9, 9)
flush
CREATE DATABASE root.sg2
CREATE TIMESERIES root.sg2.d1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
INSERT INTO root.sg2.d1(time,s1) values(1, 1)
INSERT INTO root.sg2.d1(time,s1) values(10, 10)
flush
INSERT INTO root.sg2.d1(time,s1) values(19, 19)
INSERT INTO root.sg2.d1(time,s1) values(30, 30)
flush
INSERT INTO root.sg2.d1(time,s1) values(5, 5)
INSERT INTO root.sg2.d1(time,s1) values(15, 15)
INSERT INTO root.sg2.d1(time,s1) values(26, 26)
INSERT INTO root.sg2.d1(time,s1) values(30, 30)
flush
