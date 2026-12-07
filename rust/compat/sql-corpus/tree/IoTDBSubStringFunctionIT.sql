CREATE DATABASE root.sg
CREATE TIMESERIES root.sg.s1 WITH DATATYPE=TEXT, ENCODING=PLAIN
CREATE TIMESERIES root.sg.s2 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.sg.s3 WITH DATATYPE=INT64, ENCODING=PLAIN
CREATE TIMESERIES root.sg.s4 WITH DATATYPE=FLOAT, ENCODING=PLAIN
CREATE TIMESERIES root.sg.s5 WITH DATATYPE=DOUBLE, ENCODING=PLAIN
CREATE TIMESERIES root.sg.s6 WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.sg.s7 WITH DATATYPE=DATE, ENCODING=PLAIN
CREATE TIMESERIES root.sg.s8 WITH DATATYPE=TIMESTAMP, ENCODING=PLAIN
CREATE TIMESERIES root.sg.s9 WITH DATATYPE=STRING, ENCODING=PLAIN
CREATE TIMESERIES root.sg.s10 WITH DATATYPE=BLOB, ENCODING=PLAIN
INSERT INTO root.sg(timestamp,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'abcd', 'abcd')
INSERT INTO root.sg(timestamp,s1) values(2, 'test')
INSERT INTO root.sg(timestamp,s1) values(3, 'abcdefg')
INSERT INTO root.sg(timestamp,s9) values(2, 'test')
INSERT INTO root.sg(timestamp,s9) values(3, 'abcdefg')
flush
create function constvalue as 'org.apache.iotdb.db.query.udf.example.ConstValue'
select s1,SUBSTRING(s1,1),SUBSTRING(s1,1,3),SUBSTRING(s1 from 1),SUBSTRING(s1 from 1 for 3) from root.sg
select s1,SUBSTRING(s1,11),SUBSTRING(s1,11,13),SUBSTRING(s1 from 11),SUBSTRING(s1 from 11 for 13) from root.sg
select s9,SUBSTRING(s9,1),SUBSTRING(s9,1,3),SUBSTRING(s9 from 1),SUBSTRING(s9 from 1 for 3) from root.sg
select s1,change_points(s1),SUBSTRING(s1,1),SUBSTRING(s1,1,3),SUBSTRING(s1 from 1),SUBSTRING(s1 from 1 for 3) from root.sg
select s1,change_points(s1),SUBSTRING(s1,11),SUBSTRING(s1,11,13),SUBSTRING(s1 from 11),SUBSTRING(s1 from 11 for 13) from root.sg
select s9,change_points(s1),SUBSTRING(s9,1),SUBSTRING(s9,1,3),SUBSTRING(s9 from 1),SUBSTRING(s9 from 1 for 3) from root.sg
select s1,SUBSTRING(s1) from root.sg
select SUBSTRING(s2,1,1) from root.**
select SUBSTRING(s3,1,1) from root.**
select SUBSTRING(s4,1,1) from root.**
select SUBSTRING(s5,1,1) from root.**
select SUBSTRING(s6,1,1) from root.**
select SUBSTRING(s7,1,1) from root.**
select SUBSTRING(s8,1,1) from root.**
select SUBSTRING(s10,1,1) from root.**
select SUBSTRING(s1,1.0,1) from root.**
select SUBSTRING(s1,1.0,1.1) from root.**
select SUBSTRING(s1,1,-10) from root.**
select SUBSTRING(s1,-1,10) from root.**
select SUBSTRING(s1 from -1 for 10) from root.**
select SUBSTRING(s1,'start'='1','to'='2') from root.**
