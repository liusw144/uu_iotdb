CREATE DATABASE root.db
CREATE TIMESERIES root.db.d1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.db.d1.s2 WITH DATATYPE=FLOAT, ENCODING=PLAIN
INSERT INTO root.db.d1(timestamp,s1,s2) values(1, 1, 1)
INSERT INTO root.db.d1(timestamp,s1) values(2, 2)
INSERT INTO root.db.d1(timestamp,s2) values(3, 3)
INSERT INTO root.db.d1(timestamp,s1) values(4, 4)
INSERT INTO root.db.d1(timestamp,s1,s2) values(5, 5, 5)
INSERT INTO root.db.d1(timestamp,s2) values(6, 6)
INSERT INTO root.db.d1(timestamp,s1,s2) values(5000000000, null, 7)
INSERT INTO root.db.d1(timestamp,s1,s2) values(5000000001, 8, null)
CREATE TIMESERIES root.db.d2.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.db.d2.s2 WITH DATATYPE=FLOAT, ENCODING=PLAIN
INSERT INTO root.db.d2(timestamp,s1,s2) values(1, 1, 1)
INSERT INTO root.db.d2(timestamp,s1,s2) values(2, 2, 2)
INSERT INTO root.db.d2(timestamp,s1,s2) values(5000000000, null, 3)
INSERT INTO root.db.d2(timestamp,s1,s2) values(5000000001, 4, null)
flush
select Diff(s1), diff(s2) from root.db.d1
select Diff(s1), diff(s2) from root.db.d1, root.db.d2 align by device
select Diff(s1), diff(s2) from root.db.d1, root.db.d2 order by time align by device
select Diff(s1, 'ignoreNull'='false'), diff(s2, 'ignoreNull'='false') from root.db.d1
select Diff(s1, 'ignoreNull'='false'), diff(s2, 'ignoreNull'='false') from root.db.d1, root.db.d2 align by device
select Diff(s1, 'ignoreNull'='false'), diff(s2, 'ignoreNull'='false') from root.db.d1, root.db.d2 order by time align by device
select change_points(s1), diff(s2) from root.db.d1
select change_points(s1), diff(s2) from root.db.d1, root.db.d2 align by device
select change_points(s1), diff(s2) from root.db.d1, root.db.d2 order by time align by device
select change_points(s1), diff(s2, 'ignoreNull'='false') from root.db.d1
select change_points(s1), diff(s2, 'ignoreNull'='false') from root.db.d1, root.db.d2 align by device
select change_points(s1), diff(s2, 'ignoreNull'='false') from root.db.d1, root.db.d2 order by time align by device
select s1, s2 from root.db.d1 where Diff(s1) between 1 and 2
select s1, s2 from root.db.d1 where Diff(notExist) between 1 and 2
