CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d0.s1 WITH DATATYPE=INT32,ENCODING=PLAIN
show timeseries root.sg1.d0.s1
DELETE DATABASE root.sg1
CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d0.s1 WITH DATATYPE=INT32,ENCODING=PLAIN,'LOSS'='SDT','COMPDEV'='-2'
show timeseries root.sg1.**
DELETE DATABASE root.sg1
create timeseries root.turbine.d1.s1 with datatype=FLOAT, encoding=GORILLA, compression=SNAPPY
create timeseries root.turbine.d1.s2 with datatype=FLOAT, encoding=GORILLA, compression=SNAPPY
create timeseries root.turbine.d2.s1 with datatype=FLOAT, encoding=GORILLA, compression=SNAPPY
insert into root.turbine.d1(timestamp,s1,s2) values(1,1,2)
select last ** from root.turbine
select last * from root.turbine
DELETE DATABASE root.turbine
CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d0.s0 WITH DATATYPE=DOUBLE,ENCODING=PLAIN,LOSS=SDT,COMPDEV=0.01
select s0 from root.sg1.d0
flush
select s0 from root.sg1.d0
DELETE DATABASE root.sg1
CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d0.s0 WITH DATATYPE=INT32,ENCODING=PLAIN,LOSS=SDT,COMPDEV=2
flush
insert into root.sg1.d0(timestamp,s0) values(15,10)
insert into root.sg1.d0(timestamp,s0) values(16,20)
insert into root.sg1.d0(timestamp,s0) values(17,1)
insert into root.sg1.d0(timestamp,s0) values(18,30)
flush
select * from root.sg1.**
DELETE DATABASE root.sg1
CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d0.s0 WITH DATATYPE=INT32,ENCODING=PLAIN,LOSS=SDT,COMPDEV=2, COMPMINTIME=1
flush
insert into root.sg1.d0(timestamp,s0) values(15,10)
insert into root.sg1.d0(timestamp,s0) values(16,20)
insert into root.sg1.d0(timestamp,s0) values(17,1)
insert into root.sg1.d0(timestamp,s0) values(18,30)
flush
select * from root.sg1.**
DELETE DATABASE root.sg1
CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d0.s0 WITH DATATYPE=INT32,ENCODING=PLAIN,LOSS=SDT,COMPDEV=2, COMPMAXTIME=20
flush
select * from root.sg1.**
DELETE DATABASE root.sg1
CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d0.s0 WITH DATATYPE=DOUBLE,ENCODING=PLAIN,LOSS=SDT,COMPDEV=0.01
insert into root.sg1.d0(timestamp,s0) values(2,19)
select s0 from root.sg1.d0
flush
select s0 from root.sg1.d0
DELETE DATABASE root.sg1
CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d0.s0 WITH DATATYPE=DOUBLE,ENCODING=PLAIN,LOSS=SDT,COMPDEV=0.01
select s0 from root.sg1.d0
flush
select s0 from root.sg1.d0
DELETE DATABASE root.sg1
CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d0.s0 WITH DATATYPE=DOUBLE,ENCODING=PLAIN,LOSS=SDT,COMPDEV=0.01
insert into root.sg1.d0(timestamp,s0) values(2,19)
select s0 from root.sg1.d0
flush
select s0 from root.sg1.d0
DELETE DATABASE root.sg1
select * from root.sg1.**
select count(*) from root
select * from root.sg1.** align by device
select count(*) from root align by device
CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d0.s0 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s1 WITH DATATYPE=INT32,ENCODING=PLAIN
INSERT INTO root.sg1.d0(timestamp, s0) VALUES (1, 1)
INSERT INTO root.sg1.d0(timestamp, s0) VALUES (2, 2)
INSERT INTO root.sg1.d0(timestamp, s0) VALUES (3, 3)
INSERT INTO root.sg1.d0(timestamp, s0) VALUES (4, 4)
INSERT INTO root.sg1.d0(timestamp, s1) VALUES (3, 3)
INSERT INTO root.sg1.d0(timestamp, s1) VALUES (1, 1)
flush
select * from root.sg1.** order by time desc
DELETE DATABASE root.sg1
CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d0.s1 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s2 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s3 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s4 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s5 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s6 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s7 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s8 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s9 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s10 WITH DATATYPE=INT32,ENCODING=PLAIN
flush
show timeseries root.sg1.**
DELETE DATABASE root.sg1
CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d0.s1 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s2 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s3 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s4 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s5 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s6 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s7 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s8 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s9 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s10 WITH DATATYPE=INT32,ENCODING=PLAIN
flush
show timeseries root.sg1.**
DELETE DATABASE root.sg1
CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d0.s1 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s2 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s3 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s4 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s5 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s6 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s7 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s8 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s9 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s10 WITH DATATYPE=INT32,ENCODING=PLAIN
flush
show timeseries root.sg1.**
DELETE DATABASE root.sg1
CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d0.s1 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s2 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s3 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s4 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s5 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s6 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s7 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s8 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s9 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s10 WITH DATATYPE=INT32,ENCODING=PLAIN
flush
show timeseries limit 8
DELETE DATABASE root.sg1
INSERT INTO root.sg1.d0(timestamp, s1) VALUES (5, 5)
INSERT INTO root.sg1.d0(timestamp, s2) VALUES (5, 5)
INSERT INTO root.sg1.d0(timestamp, s3) VALUES (5, 5)
INSERT INTO root.sg1.d0(timestamp, s4) VALUES (5, 5)
show timeseries limit 2 offset 1
DELETE DATABASE root.sg1
CREATE DATABASE root.db1
INSERT INTO root.db1.d0(timestamp, s1) VALUES (1, 1)
INSERT INTO root.db1.d0(timestamp, s2) VALUES (1, 2)
INSERT INTO root.db1.d0(timestamp, s3) VALUES (1, 3)
flush
show timeseries root.db1.**
show timeseries root.db1.d0.**
INSERT INTO root.db1.d0(timestamp, s4) VALUES (10, 10)
INSERT INTO root.db1.d0(timestamp, s5) VALUES (20, 20)
INSERT INTO root.db1.d0(timestamp, s6) VALUES (30, 30)
flush
show timeseries root.db1.** where time > 5
CREATE DATABASE root.db2
INSERT INTO root.db2.d0(timestamp, s1) VALUES (4, 7)
INSERT INTO root.db2.d0(timestamp, s2) VALUES (4, 8)
INSERT INTO root.db2.d1(timestamp, s1) VALUES (5, 9)
flush
show timeseries root.db*.**
DELETE DATABASE root.db1
DELETE DATABASE root.db2
CREATE DATABASE root.db1
INSERT INTO root.db1.d0(timestamp, s1) VALUES (1, 1)
INSERT INTO root.db1.d0(timestamp, s2) VALUES (1, 2)
INSERT INTO root.db1.d1(timestamp, s3) VALUES (1, 3)
flush
show devices root.db1.**
show devices root.db1.d0.**
INSERT INTO root.db1.d2(timestamp, s4) VALUES (10, 10)
INSERT INTO root.db1.d3(timestamp, s5) VALUES (20, 20)
INSERT INTO root.db1.d4(timestamp, s6) VALUES (30, 30)
flush
show devices root.db1.** where time > 5
CREATE DATABASE root.db2
INSERT INTO root.db2.d0(timestamp, s1) VALUES (4, 7)
INSERT INTO root.db2.d1(timestamp, s2) VALUES (4, 8)
INSERT INTO root.db2.d2(timestamp, s1) VALUES (5, 9)
flush
show devices root.db*.**
DELETE DATABASE root.db1
DELETE DATABASE root.db2
INSERT INTO root.sg1.d0(timestamp, s1) VALUES (5, 5)
INSERT INTO root.sg1.d1(timestamp, s2) VALUES (5, 5)
INSERT INTO root.sg1.d2(timestamp, s3) VALUES (5, 5)
INSERT INTO root.sg1.d3(timestamp, s4) VALUES (5, 5)
show devices limit 2 offset 1
DELETE DATABASE root.sg1
INSERT INTO root.sg1.d0(timestamp, s1) VALUES (5, 5)
INSERT INTO root.sg1.d1(timestamp, s2) VALUES (5, 5)
INSERT INTO root.sg1.d2(timestamp, s3) VALUES (5, 5)
INSERT INTO root.sg1.d3(timestamp, s4) VALUES (5, 5)
show devices limit 2
DELETE DATABASE root.sg1
CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d0.s0 WITH DATATYPE=INT32,ENCODING=PLAIN
INSERT INTO root.sg1.d0(timestamp, s0) VALUES (1, 1)
INSERT INTO root.sg1.d0(timestamp, s0) VALUES (10, 10)
flush
INSERT INTO root.sg1.d0(timestamp, s0) VALUES (13, 13)
INSERT INTO root.sg1.d0(timestamp, s0) VALUES (20, 20)
flush
INSERT INTO root.sg1.d0(timestamp, s0) VALUES (5, 5)
INSERT INTO root.sg1.d0(timestamp, s0) VALUES (15, 15)
flush
select s0 from root.sg1.d0 where s0 > 18
DELETE DATABASE root.sg1
CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d0.s0 WITH DATATYPE=INT32,ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d0.s1 WITH DATATYPE=INT32,ENCODING=PLAIN
INSERT INTO root.sg1.d0(timestamp, s0, s1) VALUES (1, 1, 2.2)
select s0, s1 from root.sg1.d0
DELETE DATABASE root.sg1
CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d0.s0 WITH DATATYPE=INT32,ENCODING=PLAIN
INSERT INTO root.sg1.d0(timestamp, s0) VALUES (1000, 0)
flush
INSERT INTO root.sg1.d0(timestamp, s0) VALUES (1, 1)
INSERT INTO root.sg1.d0(timestamp, s0) VALUES (10, 10)
flush
INSERT INTO root.sg1.d0(timestamp, s0) VALUES (5, 5)
INSERT INTO root.sg1.d0(timestamp, s0) VALUES (15, 15)
flush
INSERT INTO root.sg1.d0(timestamp, s0) VALUES (15, 150)
flush
select s0 from root.sg1.d0 where s0 < 100
DELETE DATABASE root.sg1
CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d0.s0 WITH DATATYPE=INT32,ENCODING=PLAIN
INSERT INTO root.sg1.d0(timestamp, s0) VALUES (1000, 1)
flush
flush
delete from root.sg1.d0.s0 where time <= 15
select * from root.sg1.**
DELETE DATABASE root.sg1
CREATE DATABASE root.sg1
flush
select s0 from root.sg1.d0
DELETE DATABASE root.sg1
CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d1.s1 with datatype=BOOLEAN, encoding=TS_2DIFF
CREATE TIMESERIES root.sg1.d1.s3 with datatype=DOUBLE, encoding=REGULAR
CREATE TIMESERIES root.sg1.d1.s4 with datatype=TEXT, encoding=TS_2DIFF
DELETE DATABASE root.sg1
CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d0.s0 WITH DATATYPE=INT64, ENCODING=RLE, COMPRESSOR=SNAPPY
CREATE TIMESERIES root.sg1.d0.s1 WITH DATATYPE=INT64, ENCODING=RLE, COMPRESSOR=SNAPPY
CREATE TIMESERIES root.sg1.d1.s0 WITH DATATYPE=INT64, ENCODING=RLE, COMPRESSOR=SNAPPY
CREATE TIMESERIES root.sg1.d1.s1 WITH DATATYPE=INT64, ENCODING=RLE, COMPRESSOR=SNAPPY
insert into root.sg1.d0(timestamp,s0,s1) values(1,1,1)
insert into root.sg1.d1(timestamp,s0,s1) values(1000,1000,1000)
insert into root.sg1.d0(timestamp,s0,s1) values(10,10,10)
select * from root.sg1.d0 where time <= 1
select * from root.sg1.d1 where s0 == 1000
select * from root.sg1.d0 where s1 == 10
DELETE DATABASE root.sg1
CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d1.s1 with datatype=FLOAT, encoding=TS_2DIFF, 'max_point_number'='4'
CREATE TIMESERIES root.sg1.d1.s2 with datatype=FLOAT, encoding=TS_2DIFF, 'max_point_number'='2.5'
CREATE TIMESERIES root.sg1.d1.s3 with datatype=FLOAT, encoding=RLE, 'max_point_number'='q'
CREATE TIMESERIES root.sg1.d1.s4 with datatype=FLOAT, encoding=RLE, 'max_point_number'='-1'
insert into root.sg1.d1(timestamp,s1,s2,s3,s4) values(1,1.1234,1.1234,1.1234,1.1234)
select s1 from root.sg1.d1
select s3 from root.sg1.d1
select s3 from root.sg1.d1
select s4 from root.sg1.d1
DELETE DATABASE root.sg1
CREATE DATABASE root.group_with_hyphen
SHOW DATABASES DETAILS root.group_with_hyphen
DELETE DATABASE root.group_with_hyphen
CREATE TIMESERIES root.sg1.d1.s1 WITH DATATYPE=INT32
CREATE TIMESERIES root.sg1.d1.s2 WITH DATATYPE=BOOLEAN
select s1, s2 from root.sg1.d1 disable align
CREATE TIMESERIES root.sg1.d1.s1 WITH DATATYPE=INT32
CREATE TIMESERIES root.sg1.d1.s2 WITH DATATYPE=BOOLEAN
select s1, s2 from root.sg1.d1
DELETE DATABASE root.sg1
CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d1.s1 with datatype=FLOAT, encoding=TS_2DIFF, 'max_point_number'='4'
CREATE TIMESERIES root.sg1.d1.s2 with datatype=FLOAT, encoding=TS_2DIFF, 'max_point_number'='2.5'
CREATE TIMESERIES root.sg1.d1.s3 with datatype=FLOAT, encoding=RLE, 'max_point_number'='q'
CREATE TIMESERIES root.sg1.d1.s4 with datatype=FLOAT, encoding=RLE, 'max_point_number'='-1'
insert into root.sg1.da1cb(timestamp,s1,s2,s3,s4) values(1,1.1234,1.1234,1.1234,1.1234)
insert into root.sg1.da1ce(timestamp,s1,s2,s3,s4) values(1,1.1234,1.1234,1.1234,1.1234)
select s1 from root.sg1.*a*
DELETE DATABASE root.sg1
CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d1.s4 WITH DATATYPE=DATE, ENCODING=PLAIN, COMPRESSOR=SNAPPY
CREATE TIMESERIES root.sg1.d1.s5 WITH DATATYPE=TIMESTAMP, ENCODING=PLAIN, COMPRESSOR=SNAPPY
CREATE TIMESERIES root.sg1.d1.s6 WITH DATATYPE=BLOB, ENCODING=PLAIN, COMPRESSOR=SNAPPY
CREATE TIMESERIES root.sg1.d1.s7 WITH DATATYPE=STRING, ENCODING=PLAIN, COMPRESSOR=SNAPPY
select * from root.sg1.**
DELETE DATABASE root.sg1
CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d1.s4 WITH DATATYPE=DATE, ENCODING=PLAIN, COMPRESSOR=SNAPPY
CREATE TIMESERIES root.sg1.d1.s5 WITH DATATYPE=TIMESTAMP, ENCODING=PLAIN, COMPRESSOR=SNAPPY
insert into root.sg1.d1(timestamp, s4) values(1, '2022-04-31')
insert into root.sg1.d1(timestamp, s5) values(1999-04-31T00:00:00.000+08:00, 1999-04-31T00:00:00.000+08:00)
DELETE DATABASE root.sg1
insert into root.sg1.d1(timestamp, s1, s2) aligned values(1, 1, 1)
insert into root.sg1.d1(timestamp, s1, s2) aligned values(2, null, 2)
insert into root.sg1.d1(timestamp, s1, s2) aligned values(3, null, 3)
flush
select s1 from root.sg1.d1 where time >= 3 and time <= 4 order by time desc
DELETE DATABASE root.sg1
