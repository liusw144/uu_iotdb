CREATE DATABASE root.db
CREATE TIMESERIES root.db.d1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.db.d1.s2 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.db.d1.s3 WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
INSERT INTO root.db.d1(timestamp,s1,s2,s3) values(1, 0, 0, true)
INSERT INTO root.db.d1(timestamp,s1,s2) values(2, null, 0)
INSERT INTO root.db.d1(timestamp,s1,s2) values(3, 0, 0)
INSERT INTO root.db.d1(timestamp,s1,s2) values(4, 0, 0)
INSERT INTO root.db.d1(timestamp,s1,s2) values(5, 1, 0)
INSERT INTO root.db.d1(timestamp,s1,s2) values(6, 1, 0)
INSERT INTO root.db.d1(timestamp,s1,s2) values(7, 1, 0)
INSERT INTO root.db.d1(timestamp,s1,s2) values(8, 0, 0)
INSERT INTO root.db.d1(timestamp,s1,s2) values(5000000000, 0, 0)
INSERT INTO root.db.d1(timestamp,s1,s2) values(5000000001, 0, 0)
CREATE TIMESERIES root.db.d2.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.db.d2.s2 WITH DATATYPE=INT32, ENCODING=PLAIN
INSERT INTO root.db.d2(timestamp,s1,s2) values(1, 0, 0)
INSERT INTO root.db.d2(timestamp,s1,s2) values(2, null, 0)
INSERT INTO root.db.d2(timestamp,s1,s2) values(5000000000, 0, 0)
INSERT INTO root.db.d2(timestamp,s1,s2) values(5000000001, 0, 0)
flush
select Count_if(s1=0 & s2=0, 3, 'ignoreNull'='true'), Count_if(s1=1 & s2=0, 3) from root.db.d1
select Count_if(s1=0 & s2=0, keep>=3, 'ignoreNull'='true'), Count_if(s1=1 & s2=0, keep>=3) from root.db.d1
select Count_if(s1=0 & s2=0, keep<3, 'ignoreNull'='true'), Count_if(s1=1 & s2=0, keep<3) from root.db.d1
select Count_if(s1=0 & s2=0, 3, 'ignoreNull'='false'), Count_if(s1=1 & s2=0, 3, 'ignoreNull'='false') from root.db.d1
select Count_if(s1=0 & s2=0, keep>=3, 'ignoreNull'='false'), Count_if(s1=1 & s2=0, keep>=3, 'ignoreNull'='false') from root.db.d1
select Count_if(s1=0 & s2=0, keep<3, 'ignoreNull'='false'), Count_if(s1=1 & s2=0, keep<3, 'ignoreNull'='false') from root.db.d1
select Count_if(s1=0 & s2=0, 3, 'ignoreNull'='true'), Count_if(s1=1 & s2=0, 3) from root.db.* align by device
select Count_if(s1=0 & s2=0, 3, 'ignoreNull'='true') from root.db.d1 having Count_if(s1=1 & s2=0, 3) > 1
select Count_if(s1=0 & s2=0, 3, 'ignoreNull'='true') from root.db.d1 having Count_if(s1=1 & s2=0, 3) > 0
select Count_if(s1=0 & s2=0, 3, 'ignoreNull'='true') from root.db.d1 having Count_if(s1=1 & s2=0, 3) > 1 align by device
select Count_if(s1=0 & s2=0, 3, 'ignoreNull'='true') from root.db.d1 having Count_if(s1=1 & s2=0, 3) > 0 align by device
select Count_if(s3, 1) from root.db.d1
select Count_if(s3, 1, "attr1"="1","attr2"="2","attr3"="3") from root.db.d1
select Count_if(s1=0 & s2=0, 3) from root.db.* group by level = 1
select Count_if(s1=0 & s2=0, keep>=3) from root.db.* group by level = 1
select Count_if(s1=0 & s2=0, 3) from root.db.* group by level = 2
select Count_if(s1=0 & s2=0, keep>=3) from root.db.* group by level = 2
