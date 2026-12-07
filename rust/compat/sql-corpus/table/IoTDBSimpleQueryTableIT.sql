CREATE DATABASE test
USE test
CREATE TABLE table1(device STRING TAG, s1 INT32 FIELD)
describe table1
CREATE DATABASE test
USE test
CREATE TABLE table1(device STRING TAG, s1 INT32 FIELD)
SELECT * FROM table1 LIMIT 0
SELECT * FROM table1 ORDER BY time LIMIT 0
create timeseries root.turbine.d1.s1 with datatype=FLOAT, encoding=GORILLA, compression=SNAPPY
create timeseries root.turbine.d1.s2 with datatype=FLOAT, encoding=GORILLA, compression=SNAPPY
create timeseries root.turbine.d2.s1 with datatype=FLOAT, encoding=GORILLA, compression=SNAPPY
insert into root.turbine.d1(timestamp,s1,s2) values(1,1,2)
select last ** from root
select last * from root
select * from root.**
select count(*) from root
select * from root.** align by device
select count(*) from root align by device
CREATE DATABASE test
USE test
CREATE TABLE table1(device STRING TAG, s0 INT32 FIELD, s1 INT32 FIELD)
INSERT INTO table1(device, time, s0) VALUES ('d0', 1, 1)
INSERT INTO table1(device, time, s0) VALUES ('d0',2, 2)
INSERT INTO table1(device, time, s0) VALUES ('d0',3, 3)
INSERT INTO table1(device, time, s0) VALUES ('d0',4, 4)
INSERT INTO table1(device, time, s1) VALUES ('d0',3, 3)
INSERT INTO table1(device, time, s1) VALUES ('d0',1, 1)
flush
select * from table1 order by time desc
CREATE DATABASE test
USE test
CREATE TABLE table1(device STRING TAG, s1 INT32 FIELD, s2 INT32 FIELD, s3 INT32 FIELD, s4 INT32 FIELD, s5 INT32 FIELD, s6 INT32 FIELD, s7 INT32 FIELD, s8 INT32 FIELD, s9 INT32 FIELD, s10 INT32 FIELD)
flush
describe table1
CREATE DATABASE test
USE test
CREATE TABLE table1(device STRING TAG, s1 INT32 FIELD, s2 INT32 FIELD, s3 INT32 FIELD, s4 INT32 FIELD, s5 INT32 FIELD, s6 INT32 FIELD, s7 INT32 FIELD, s8 INT32 FIELD, s9 INT32 FIELD, s10 INT32 FIELD)
flush
describe table1
CREATE DATABASE test
USE test
CREATE TABLE table1(device STRING TAG, s1 INT32 FIELD, s2 INT32 FIELD, s3 INT32 FIELD, s4 INT32 FIELD, s5 INT32 FIELD, s6 INT32 FIELD, s7 INT32 FIELD, s8 INT32 FIELD, s9 INT32 FIELD, s10 INT32 FIELD)
flush
describe table1
CREATE DATABASE test
USE test
CREATE TABLE table1(device STRING TAG, s1 INT32 FIELD, s2 INT32 FIELD, s3 INT32 FIELD, s4 INT32 FIELD, s5 INT32 FIELD, s6 INT32 FIELD, s7 INT32 FIELD, s8 INT32 FIELD, s9 INT32 FIELD, s10 INT32 FIELD)
flush
describe table1 limit 8
CREATE DATABASE test
USE test
CREATE TABLE table1(device STRING TAG, s1 INT32 FIELD, s2 INT32 FIELD, s3 INT32 FIELD, s4 INT32 FIELD)
describe table1 offset 1 limit 2
INSERT INTO root.sg1.d0(timestamp, s1) VALUES (5, 5)
INSERT INTO root.sg1.d1(timestamp, s2) VALUES (5, 5)
INSERT INTO root.sg1.d2(timestamp, s3) VALUES (5, 5)
INSERT INTO root.sg1.d3(timestamp, s4) VALUES (5, 5)
show devices limit 2 offset 1
INSERT INTO root.sg1.d0(timestamp, s1) VALUES (5, 5)
INSERT INTO root.sg1.d1(timestamp, s2) VALUES (5, 5)
INSERT INTO root.sg1.d2(timestamp, s3) VALUES (5, 5)
INSERT INTO root.sg1.d3(timestamp, s4) VALUES (5, 5)
show devices limit 2
CREATE DATABASE test
USE test
CREATE TABLE table1(device STRING TAG, s0 INT32 FIELD)
INSERT INTO table1(time, device, s0) VALUES (1,'d0',1)
INSERT INTO table1(time, device, s0) VALUES (10,'d0',10)
flush
INSERT INTO table1(time, device, s0) VALUES (13,'d0',13)
INSERT INTO table1(time, device, s0) VALUES (20,'d0',20)
flush
INSERT INTO table1(time, device, s0) VALUES (5,'d0',5)
INSERT INTO table1(time, device, s0) VALUES (15,'d0',15)
flush
select s0 from table1 where s0 > 18
CREATE DATABASE test
USE test
CREATE TABLE table1(device STRING TAG, s0 INT32 FIELD, s1 INT32 FIELD)
INSERT INTO table1(time, device, s0, s1) VALUES (1, 'd0', 1, 2.2)
select s0, s1 from table1
CREATE DATABASE test
USE test
CREATE TABLE table1(device STRING TAG, s0 INT32 FIELD)
INSERT INTO table1(time, device, s0) VALUES (1000, 'd0', 0)
flush
INSERT INTO table1(time, device, s0) VALUES (1, 'd0', 1)
INSERT INTO table1(time, device, s0) VALUES (10, 'd0', 10)
flush
INSERT INTO table1(time, device, s0) VALUES (5, 'd0', 5)
INSERT INTO table1(time, device, s0) VALUES (15, 'd0', 15)
flush
INSERT INTO table1(time, device, s0) VALUES (15, 'd0', 150)
flush
select s0 from table1 where s0 < 100
CREATE DATABASE test
USE test
CREATE TABLE table1(device STRING TAG, s0 INT32 FIELD)
INSERT INTO table1(time, device, s0) VALUES (1000, 'd0', 1)
flush
flush
delete from table1 where time <= 15
select * from table1
CREATE DATABASE test
USE test
flush
select s0 from table1
CREATE DATABASE test
USE test
CREATE TABLE table1(device STRING TAG, s0 INT32 FIELD, s1 INT32 FIELD)
insert into table1(time,device,s0,s1) values(1,'d0',1,1)
insert into table1(time,device,s0,s1) values(1000,'d1',1000,1000)
insert into table1(time,device,s0,s1) values(10,'d0',10,10)
select * from table1 where device='d0' and time <= 1
select * from table1 where device='d1' and s0 = 1000
select * from table1 where device='d0' and s1 = 10
CREATE DATABASE group_with_hyphen
SHOW DATABASES
CREATE DATABASE test
USE test
CREATE TABLE table1(device STRING TAG, s1 INT32 FIELD, s2 BOOLEAN FIELD)
select time, s1, s2 from table1
CREATE DATABASE test
USE test
CREATE TABLE table1(device STRING TAG, s4 DATE FIELD, s5 TIMESTAMP FIELD, s6 BLOB FIELD, s7 STRING FIELD)
select * from table1
