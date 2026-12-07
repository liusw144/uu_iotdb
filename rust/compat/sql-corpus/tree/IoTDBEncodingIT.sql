CREATE TIMESERIES root.test1.s0 WITH DATATYPE=INT64,ENCODING=REGULAR
CREATE TIMESERIES root.db_0.tab0.salary WITH DATATYPE=INT64,ENCODING=TS_2DIFF
insert into root.db_0.tab0(time,salary) values(1,1100)
insert into root.db_0.tab0(time,salary) values(2,1200)
insert into root.db_0.tab0(time,salary) values(3,1300)
insert into root.db_0.tab0(time,salary) values(4,1400)
flush
select * from root.db_0.tab0
CREATE TIMESERIES root.db_0.tab0.salary WITH DATATYPE=INT64,ENCODING=TS_2DIFF
insert into root.db_0.tab0(time,salary) values(1,1200)
insert into root.db_0.tab0(time,salary) values(2,1100)
insert into root.db_0.tab0(time,salary) values(7,1000)
insert into root.db_0.tab0(time,salary) values(4,2200)
flush
select * from root.db_0.tab0
CREATE TIMESERIES root.db_0.tab0.salary WITH DATATYPE=INT64,ENCODING=RLE
insert into root.db_0.tab0(time,salary) values(1,1100)
insert into root.db_0.tab0(time,salary) values(2,1200)
insert into root.db_0.tab0(time,salary) values(3,1300)
insert into root.db_0.tab0(time,salary) values(4,1400)
flush
select * from root.db_0.tab0
CREATE TIMESERIES root.db_0.tab0.salary WITH DATATYPE=INT64,ENCODING=RLE
insert into root.db_0.tab0(time,salary) values(1,1200)
insert into root.db_0.tab0(time,salary) values(2,1100)
insert into root.db_0.tab0(time,salary) values(7,1000)
insert into root.db_0.tab0(time,salary) values(4,2200)
flush
select * from root.db_0.tab0
CREATE TIMESERIES root.db_0.tab0.salary WITH DATATYPE=INT64,ENCODING=GORILLA
insert into root.db_0.tab0(time,salary) values(1,1100)
insert into root.db_0.tab0(time,salary) values(2,1200)
insert into root.db_0.tab0(time,salary) values(3,1300)
insert into root.db_0.tab0(time,salary) values(4,1400)
flush
select * from root.db_0.tab0
CREATE TIMESERIES root.db_0.tab0.salary WITH DATATYPE=INT64,ENCODING=GORILLA
insert into root.db_0.tab0(time,salary) values(1,1200)
insert into root.db_0.tab0(time,salary) values(2,1100)
insert into root.db_0.tab0(time,salary) values(7,1000)
insert into root.db_0.tab0(time,salary) values(4,2200)
flush
select * from root.db_0.tab0
CREATE TIMESERIES root.db_0.tab0.salary WITH DATATYPE=INT64,ENCODING=ZIGZAG
insert into root.db_0.tab0(time,salary) values(1,1100)
insert into root.db_0.tab0(time,salary) values(2,1200)
insert into root.db_0.tab0(time,salary) values(3,1300)
insert into root.db_0.tab0(time,salary) values(4,1400)
flush
select * from root.db_0.tab0
CREATE TIMESERIES root.db_0.tab0.salary WITH DATATYPE=INT64,ENCODING=ZIGZAG
insert into root.db_0.tab0(time,salary) values(1,1200)
insert into root.db_0.tab0(time,salary) values(2,1100)
insert into root.db_0.tab0(time,salary) values(7,1000)
insert into root.db_0.tab0(time,salary) values(4,2200)
flush
select * from root.db_0.tab0
CREATE TIMESERIES root.db_0.tab0.city WITH DATATYPE=TEXT,ENCODING=DICTIONARY
insert into root.db_0.tab0(time,city) values(1,"Nanjing")
insert into root.db_0.tab0(time,city) values(2,"Nanjing")
insert into root.db_0.tab0(time,city) values(3,"Beijing")
insert into root.db_0.tab0(time,city) values(4,"Shanghai")
flush
select * from root.db_0.tab0
CREATE TIMESERIES root.db_0.tab0.city WITH DATATYPE=TEXT,ENCODING=DICTIONARY
insert into root.db_0.tab0(time,city) values(1,"Nanjing")
insert into root.db_0.tab0(time,city) values(2,"Nanjing")
insert into root.db_0.tab0(time,city) values(4,"Beijing")
insert into root.db_0.tab0(time,city) values(3,"Shanghai")
flush
select * from root.db_0.tab0
CREATE DATABASE root.turbine1
create timeseries root.turbine1.d1.s1 with datatype=DOUBLE, encoding=PLAIN, compression=SNAPPY
insert into root.turbine1.d1(timestamp,s1) values(1,1.2345678)
select * from root.turbine1.**
CREATE DATABASE root.turbine1
create timeseries root.turbine1.d1.s1 with datatype=DOUBLE, encoding=RLE, compression=SNAPPY
insert into root.turbine1.d1(timestamp,s1) values(1,1.2345678)
select * from root.turbine1.**
CREATE DATABASE root.turbine1
create timeseries root.turbine1.d1.s1 with datatype=FLOAT, encoding=PLAIN, compression=SNAPPY
insert into root.turbine1.d1(timestamp,s1) values(1,1.2345678)
select * from root.turbine1.**
CREATE DATABASE root.turbine1
create timeseries root.turbine1.d1.s1 with datatype=FLOAT, encoding=RLE, compression=SNAPPY
insert into root.turbine1.d1(timestamp,s1) values(1,1.2345678)
select * from root.turbine1.**
SHOW TIMESERIES root.db1.**
DROP DATABASE root.db1
SHOW TIMESERIES root.db1.**
