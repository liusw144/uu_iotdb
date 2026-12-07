CREATE DATABASE test
USE test
CREATE TABLE table1(s1 INT32 FIELD)
INSERT INTO table1(time,s1) values(1, 1)
INSERT INTO table1(time,s1) values(2, 2)
INSERT INTO table1(time,s1) values(3, 3)
flush
INSERT INTO table1(time,s1) values(4, 4)
INSERT INTO table1(time,s1) values(5, 5)
INSERT INTO table1(time,s1) values(6, 6)
flush
INSERT INTO table1(time,s1) values(7, 7)
INSERT INTO table1(time,s1) values(8, 8)
INSERT INTO table1(time,s1) values(9, 9)
flush
SELECT * FROM SESSION (DATA => (SELECT TIME, s1 FROM table1 ORDER BY TIME DESC LIMIT 10) ORDER BY TIME, GAP => 2s)
