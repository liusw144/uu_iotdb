CREATE DATABASE root.test
CREATE TIMESERIES root.test.sg1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.test.sg1.s2 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.test.sg1.s3 WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.test.sg1.s4 WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.test.sg1.s5 WITH DATATYPE=TEXT, ENCODING=PLAIN
INSERT INTO root.test.sg1(timestamp,s1,s3,s4) values(1, 1, true, false)
INSERT INTO root.test.sg1(timestamp,s1,s3) values(2, 2, true)
INSERT INTO root.test.sg1(timestamp,s1,s4) values(3, 3, false)
flush
select s1=s2, s1>s2, s1<s2, s5 like "test" , s2 in (1,2), s2 between 1 and 3 from root.test.sg1
select s1,s2 is null, s2 is not null, s5 is null, s5 is not null from root.test.sg1
select s3||s3, s4&&s4, s3||s4, s3&&s4 from root.test.sg1
select s1, s3, s4 from root.** where s2>0
select s1, s3, s4 from root.** where s2 is not null
select s1, s3, s4 from root.** where s2 is null && s5 is null
select s1, s3, s4 from root.** where s2 is null && s5 is null align by device
select s1, s3, s4, notExist from root.**
select s1, s3, s4 from root.** where notExist>0
select s1, s3, s4 from root.** where notExist=0
select s1, s3, s4 from root.** where notExist!=0
select s1, s3, s4 from root.** where diff(notExist)>0
select s1, s3, s4 from root.** where diff(notExist) is null
