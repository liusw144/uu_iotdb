CREATE DATABASE root.sg1
CREATE DATABASE root.sg2
CREATE TIMESERIES root.sg1.d1.status WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d1.temperature WITH DATATYPE=DOUBLE, ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d2.status WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d2.temperature WITH DATATYPE=DOUBLE, ENCODING=PLAIN
CREATE TIMESERIES root.sg2.d1.status WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.sg2.d1.temperature WITH DATATYPE=DOUBLE, ENCODING=PLAIN
CREATE TIMESERIES root.sg2.d2.temperature WITH DATATYPE=DOUBLE, ENCODING=PLAIN
INSERT INTO root.sg1.d1(timestamp,status) values(150,true)
INSERT INTO root.sg1.d1(timestamp,status,temperature) values(200,false,20.71)
INSERT INTO root.sg1.d1(timestamp,status,temperature) values(600,false,71.12)
INSERT INTO root.sg1.d2(timestamp,status,temperature) values(200,false,42.66)
INSERT INTO root.sg1.d2(timestamp,status,temperature) values(300,false,46.77)
INSERT INTO root.sg1.d2(timestamp,status,temperature) values(700,true,62.15)
INSERT INTO root.sg2.d1(timestamp,status,temperature) values(100,3,88.24)
INSERT INTO root.sg2.d1(timestamp,status,temperature) values(500,5,125.5)
INSERT INTO root.sg2.d2(timestamp,temperature) values(200,105.5)
INSERT INTO root.sg2.d2(timestamp,temperature) values(800,61.22)
select sum(temperature), sum(temperature) from root.sg1.* GROUP BY level=1
select sum(temperature) from root.sg2.* GROUP BY level=1
select sum(temperature) from root.*.* GROUP BY level=0
select sum(temperature) from root.sg1.* GROUP BY level=1,2
select avg(temperature) from root.sg1.* GROUP BY level=1
select avg(temperature) from root.sg2.* GROUP BY level=1
select avg(temperature) from root.*.* GROUP BY level=0
select avg(temperature) from root.sg1.* GROUP BY level=1, 2
select count(status), min_time(temperature) from root.*.* GROUP BY level=2
select max_time(status), count(temperature) from root.sg1.* GROUP BY level=2
select max_time(status) from root.*.* GROUP BY level=1, 2
select last_value(temperature), max_value(temperature) from root.*.* GROUP BY level=0
select last_value(temperature), max_value(temperature) from root.sg1.* GROUP BY level=2
select count(*) from root.*.* GROUP BY level=0
select count(**) from root GROUP BY level=0
select count(status) from root.*.* GROUP BY level=0
select count(temperature) as ct from root.sg1.d1, root.sg1.d2 GROUP BY level=1
select count(temperature) as ct from root.sg1.* GROUP BY level=1
select count(*) as ct from root.sg1.d1 GROUP BY level=0
select count(temperature) as ct from root.sg1.* GROUP BY level=2
select count(temperature) as ct from root.sg1.d1, root.sg2.d2 GROUP BY level=2
select count(temperature) as ct, count(temperature) as ct2 from root.sg1.d1 GROUP BY level=2
select count(temperature), count(status) from root.*.* GROUP BY level=1 slimit 2
select count(temperature), count(status) from root.*.* GROUP BY level=1 slimit 2 soffset 1
select count(temperature), count(status) from root.*.* GROUP BY level=1,2 slimit 1 soffset 4
select last_value(status) from root.*.* GROUP BY level=0
select temperature from root.sg1.* group by level = 2
select count(status),count(status) from root.sg*.** GROUP BY level=0
