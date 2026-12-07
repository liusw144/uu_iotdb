CREATE DATABASE root.sg
CREATE TIMESERIES root.sg.d1.s1(speed) WITH DATATYPE=FLOAT, ENCODING=RLE
CREATE TIMESERIES root.sg.d1.s2(temperature) WITH DATATYPE=FLOAT, ENCODING=RLE
CREATE TIMESERIES root.sg.d2.s1(speed) WITH DATATYPE=FLOAT, ENCODING=RLE
CREATE TIMESERIES root.sg.d2.s2(temperature) WITH DATATYPE=FLOAT, ENCODING=RLE
CREATE TIMESERIES root.sg.d2.s3(power) WITH DATATYPE=FLOAT, ENCODING=RLE
INSERT INTO root.sg.d1(timestamp,speed,temperature) values(100, 10.1, 20.7)
INSERT INTO root.sg.d1(timestamp,speed,temperature) values(200, 15.2, 22.9)
INSERT INTO root.sg.d1(timestamp,speed,temperature) values(300, 30.3, 25.1)
INSERT INTO root.sg.d1(timestamp,speed,temperature) values(400, 50.4, 28.3)
INSERT INTO root.sg.d2(timestamp,speed,temperature,power) values(100, 11.1, 20.2, 80.0)
INSERT INTO root.sg.d2(timestamp,speed,temperature,power) values(200, 20.2, 21.8, 81.0)
INSERT INTO root.sg.d2(timestamp,speed,temperature,power) values(300, 45.3, 23.4, 82.0)
INSERT INTO root.sg.d2(timestamp,speed,temperature,power) values(400, 73.4, 26.3, 83.0)
CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d1.s2 WITH DATATYPE=INT32, ENCODING=PLAIN
INSERT INTO root.sg1.d1(timestamp, s1, s2) VALUES (0, -1, 1)
INSERT INTO root.sg1.d1(timestamp, s1, s2) VALUES (1, -2, 2)
INSERT INTO root.sg1.d1(timestamp, s1, s2) VALUES (2, -3, 3)
CREATE DATABASE root.sg2
CREATE TIMESERIES root.sg2.d1.s1 WITH DATATYPE=FLOAT, ENCODING=RLE
CREATE TIMESERIES root.sg2.d1.s2 WITH DATATYPE=FLOAT, ENCODING=RLE
CREATE TIMESERIES root.sg2.d2.s1 WITH DATATYPE=FLOAT, ENCODING=RLE
CREATE TIMESERIES root.sg2.d2.s2 WITH DATATYPE=FLOAT, ENCODING=RLE
CREATE TIMESERIES root.sg2.d2.s3 WITH DATATYPE=FLOAT, ENCODING=RLE
INSERT INTO root.sg2.d1(timestamp,s1,s2) values(100, 10.1, 20.7)
INSERT INTO root.sg2.d1(timestamp,s1,s2) values(200, 15.2, 22.9)
INSERT INTO root.sg2.d1(timestamp,s1,s2) values(300, 30.3, 25.1)
INSERT INTO root.sg2.d1(timestamp,s1,s2) values(400, 50.4, 28.3)
INSERT INTO root.sg2.d2(timestamp,s1,s2,s3) values(100, 11.1, 20.2, 80.0)
INSERT INTO root.sg2.d2(timestamp,s1,s2,s3) values(200, 20.2, 21.8, 81.0)
INSERT INTO root.sg2.d2(timestamp,s1,s2,s3) values(300, 45.3, 23.4, 82.0)
INSERT INTO root.sg2.d2(timestamp,s1,s2,s3) values(400, 73.4, 26.3, 83.0)
select speed, temperature from root.sg.d1
select speed, speed, s2 from root.sg.d1
select last speed, temperature from root.sg.d1
select last speed, s1, speed, s2 from root.sg.d1
select count(speed), max_value(temperature) from root.sg.*
ALTER timeseries root.sg.d2.s3 UPSERT ALIAS='powerNew'
select powerNew from root.sg.d2
select s3 as power from root.sg2.*
select s1 as speed, s2 as temperature from root.sg2.d1
select s1 as speed, s2 from root.sg2.d1
select s1 as speed from root.sg2.*
select count(s1) as s1_num, max_value(s2) as s2_max from root.sg2.d1
select count(s1) as s1_num from root.sg2.*
select s1 as speed, s2 as temperature from root.sg2.d1 align by device
select s1 as speed, s2 from root.sg2.* align by device
select s1 as speed, s1 from root.sg2.d1 align by device
select count(s1) as s1_num, count(s2), count(s3) as s3_num from root.sg2.d2 align by device
select * as speed from root.sg2.d1 align by device
select last s1 as speed, s2 from root.sg2.d1
select last s1 as speed, s1, s2 as temperature from root.sg2.d1
select last s1 as speed from root.sg2.*
select -s1, sin(cos(tan(s1))) as a, cos(s2), top_k(s1 + s1, 'k'='1') as b from root.sg1.d1 WHERE time >= 1509466140000
select -s1, sin(cos(tan(s1))) as a, cos(s2), top_k(s1 + s1, 'k'='1') as b from root.sg1.d1
select -s1, -s1, sin(cos(tan(s1))) as a, sin(cos(tan(s1))), cos(s2), top_k(s1 + s1, 'k'='1') as b, cos(s2) from root.sg1.d1
select s1, s2, sin(s1+s2) as a from root.sg1.d1
select count(temperature),COUNT(s2),CoUnT(temperature) from root.sg.*
select count(s2),COUNT(temperature),CoUnT(s2) from root.sg.* group by level = 1
