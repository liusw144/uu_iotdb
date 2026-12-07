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
INSERT INTO root.sg(timestamp,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'abcd','abcd')
INSERT INTO root.sg(timestamp,s1) values(2, 'test\\')
INSERT INTO root.sg(timestamp,s1) values(3, 'abcd\\')
INSERT INTO root.sg(timestamp,s9) values(2, 'test\\')
INSERT INTO root.sg(timestamp,s9) values(3, 'abcd\\')
flush
create function constvalue as 'org.apache.iotdb.db.query.udf.example.ConstValue'
select REPLACE(s1, 'ab', 'AB'), REPLACE(s1, '\', 'a') from root.sg
select REPLACE(s9, 'ab', 'AB'), REPLACE(s9, '\', 'a') from root.sg
select constvalue(s1),REPLACE(s1, 'ab', 'AB'), REPLACE(s1, '\', 'a') from root.sg
select REPLACE(s1, 'b') from root.sg
select REPLACE(s2, 'a', 'b') from root.sg
select REPLACE(s3, 'a', 'b') from root.sg
select REPLACE(s4, 'a', 'b') from root.sg
select REPLACE(s5, 'a', 'b') from root.sg
select REPLACE(s6, 'a', 'b') from root.sg
select REPLACE(s7, 'a', 'b') from root.sg
select REPLACE(s8, 'a', 'b') from root.sg
select REPLACE(s10, 'a', 'b') from root.sg
