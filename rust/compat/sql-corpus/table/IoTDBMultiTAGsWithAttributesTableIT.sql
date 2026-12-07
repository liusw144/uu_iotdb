CREATE DATABASE db
USE db
CREATE TABLE table0 (device string tag, level string tag, attr1 string attribute, attr2 string attribute, num int32 field, bigNum int64 field, floatNum FLOAT field, str TEXT field, bool BOOLEAN field, date DATE field, blob BLOB field, ts TIMESTAMP field, stringV STRING field, doubleNum DOUBLE field)
insert into table0(device, level, attr1, attr2, time,num,bigNum,floatNum,str,bool) values('d1', 'l1', 'c', 'd', 0,3,2947483648,231.2121,'coconut',FALSE)
insert into table0(device, level, attr1, attr2, time,num,bigNum,floatNum,str,bool,blob,ts,doubleNum) values('d1', 'l2', 'y', 'z', 20,2,2147483648,434.12,'pineapple',TRUE,X'108DCD62',2024-09-24T06:15:35.000+00:00,6666.8)
insert into table0(device, level, attr1, attr2, time,num,bigNum,floatNum,str,bool) values('d1', 'l3', 't', 'a', 40,1,2247483648,12.123,'apricot',TRUE)
insert into table0(device, level, time,num,bigNum,floatNum,str,bool) values('d1', 'l4', 80,9,2147483646,43.12,'apple',FALSE)
insert into table0(device, level, time,num,bigNum,floatNum,str,bool) values('d1', 'l5', 100,8,2147483964,4654.231,'papaya',TRUE)
insert into table0(device, level, time,num,bigNum,floatNum,str,bool) values('d1', 'l1', 31536000000,6,2147483650,1231.21,'banana',TRUE)
insert into table0(device, level, time,num,bigNum,floatNum,str,bool) values('d1', 'l2',31536000100,10,3147483648,231.55,'pumelo',FALSE)
insert into table0(device,level, time,num,bigNum,floatNum,str,bool,doubleNum) values('d1', 'l3',31536000500,4,2147493648,213.1,'peach',FALSE,6666.3)
insert into table0(device, level, time,num,bigNum,floatNum,str,bool,blob,ts,stringV) values('d1', 'l4',31536001000,5,2149783648,56.32,'orange',FALSE,X'108DCD62',2024-09-15T06:15:35.000+00:00,'test-string1')
insert into table0(device, level, time,num,bigNum,floatNum,str,bool,blob,ts) values('d1', 'l5',31536010000,7,2147983648,213.112,'lemon',TRUE,X'108DCD63',2024-09-25T06:15:35.000+00:00)
insert into table0(device, level, time,num,bigNum,floatNum,str,bool) values('d1', 'l1',31536100000,11,2147468648,54.121,'pitaya',FALSE)
insert into table0(device,level,attr1,attr2,time,num,bigNum,floatNum,str,bool) values('d2','l1','d','c',0,3,2947483648,231.2121,'coconut',FALSE)
insert into table0(device,level,attr1,time,num,bigNum,floatNum,str,bool) values('d2','l2', 'vv', 31536000100,10,3147483648,231.55,'pumelo',FALSE)
insert into table0(device, level, attr1, attr2, time,num,bigNum,floatNum,str,bool) values('d1', 'l2', 'yy', 'zz', 41536000000,12,2146483648,45.231,'strawberry',FALSE)
flush
insert into table0(device, level, time,num,bigNum,floatNum,str,bool) values('d1', 'l3',41536000020,14,2907483648,231.34,'cherry',FALSE)
insert into table0(device, level, time,num,bigNum,floatNum,str,bool) values('d1', 'l4',41536900000,13,2107483648,54.12,'lychee',TRUE)
insert into table0(device, level, time,num,bigNum,floatNum,str,bool,date) values('d1', 'l5',51536000000,15,3147483648,235.213,'watermelon',TRUE,'2022-01-01')
insert into table0(device,level,time,num,bigNum,floatNum,str,bool) values('d2','l2',20,2,2147483648,434.12,'pineapple',TRUE)
insert into table0(device,level,time,num,bigNum,floatNum,str,bool) values('d2','l3',40,1,2247483648,12.123,'apricot',TRUE)
insert into table0(device,level,time,num,bigNum,floatNum,str,bool,blob,ts,stringV,doubleNum) values('d2','l4',80,9,2147483646,43.12,'apple',FALSE,X'108DCD63',2024-09-20T06:15:35.000+00:00,'test-string2',6666.7)
insert into table0(device,level,time,num,bigNum,floatNum,str,bool) values('d2','l5',100,8,2147483964,4654.231,'papaya',TRUE)
insert into table0(device,level,time,num,bigNum,floatNum,str,bool) values('d2','l1',31536000000,6,2147483650,1231.21,'banana',TRUE)
insert into table0(device,level,time,num,bigNum,floatNum,str,bool) values('d2','l3',31536000500,4,2147493648,213.1,'peach',FALSE)
insert into table0(device,level,time,num,bigNum,floatNum,str,bool) values('d2','l4',31536001000,5,2149783648,56.32,'orange',FALSE)
insert into table0(device,level,time,num,bigNum,floatNum,str,bool) values('d2','l5',31536010000,7,2147983648,213.112,'lemon',TRUE)
flush
insert into table0(device,level,time,num,bigNum,floatNum,str,bool,ts,StringV) values('d2','l1',31536100000,11,2147468648,54.121,'pitaya',FALSE,2024-08-01T06:15:35.000+00:00,'test-string3')
insert into table0(device,level,time,num,bigNum,floatNum,str,bool) values('d2','l2',41536000000,12,2146483648,45.231,'strawberry',FALSE)
insert into table0(device,level,time,num,bigNum,floatNum,str,bool,doubleNum) values('d2','l3',41536000020,14,2907483648,231.34,'cherry',FALSE,6666.4)
insert into table0(device,level,time,num,bigNum,floatNum,str,bool) values('d2','l4',41536900000,13,2107483648,54.12,'lychee',TRUE)
insert into table0(device,level,time,num,bigNum,floatNum,str,bool,date) values('d2','l5',51536000000,15,3147483648,235.213,'watermelon',TRUE,'2023-01-01')
CREATE TABLE table1 (device string tag, level string tag, attr1 string attribute, attr2 string attribute, num int32 field, bigNum int64 field, floatNum double field, str TEXT field, bool BOOLEAN field, date DATE field, blob BLOB field, doubleNum DOUBLE field)
insert into table1(device, level, attr1, attr2, time, num, bigNum, floatNum, str, bool, date, blob) values('d1', 'l1', 'c', 'd', 0, 3, 2947483648,231.2121, 'coconut', FALSE, '2023-01-01', X'100DCD62')
insert into table1(device, level, attr1, attr2, time, num, bigNum, floatNum, str, bool, blob) values('d1', 'l2', 'y', 'z', 20, 2, 2147483648,434.12, 'pineapple', TRUE, X'101DCD62')
insert into table1(device, level, attr1, attr2, time, num, bigNum, floatNum, str, bool, blob) values('d1', 'l3', 't', 'a', 40, 1, 2247483648,12.123, 'apricot', TRUE, null)
insert into table1(device, level, time, num, bigNum, floatNum, str, bool, blob) values('d1', 'l4', 80, 9, 2147483646, 43.12, 'apple', FALSE, X'104DCD62')
insert into table1(device, level, time, num, bigNum, floatNum, str, bool, date, blob) values('d1', 'l5', 100, 8, 2147483964, 4654.231, 'papaya', TRUE, '2023-05-01', null)
flush
insert into table1(device, level, time, num, bigNum, floatNum, str, bool, blob) values('d1', 'l1', 31536000000, 6, 2147483650, 1231.21, 'banana', TRUE, X'106DCD62')
insert into table1(device, time, num, bigNum, floatNum, str, bool, blob) values('d999', 31536000000, 6, 2147483650, 1231.21, 'banana', TRUE, X'107DCD62')
insert into table1(level, time, num, bigNum, floatNum, str, bool, date, blob) values('l999', 31536000000, 6, 2147483650, 1231.21, 'banana', TRUE, '2023-10-01', X'108DCD62')
flush
insert into table1(time, device, level, attr1, attr2, num,bigNum,floatNum,str,bool) values(0, 'd11', 'l11', 'c', 'd', 3, 2947483648, 231.2121, 'coconut', FALSE)
flush
insert into table1(time, device, level, attr1, attr2, num,bigNum,floatNum,str,bool) values(10, 'd11', 'l11', 'c', 'd', 3, 2947483648, 231.2121, 'coconut', FALSE)
flush
insert into table1(time, device, level, attr1, attr2, num,bigNum,floatNum,str,bool) values(20, 'd11', 'l11', 'c', 'd', 3, 2947483648, 231.2121, 'coconut', FALSE)
flush
insert into table1(time, device, level, attr1, attr2, num,bigNum,floatNum,str,bool) values(30, 'd11', 'l11', 'c', 'd', 3, 2947483648, 231.2121, 'coconut', FALSE)
flush
insert into table1(time, device, level, attr1, attr2, num,bigNum,floatNum,str,bool) values(40, 'd11', 'l11', 'c', 'd', 3, 2947483648, 231.2121, 'coconut', FALSE)
create table students(region STRING TAG, student_tag INT32 FIELD, name STRING FIELD, genders text FIELD, date_of_birth DATE FIELD)
create table teachers(region STRING TAG, teacher_tag INT32 FIELD, course_tag INT32 FIELD, age INT32 FIELD)
create table courses(course_tag STRING TAG, course_name STRING FIELD, teacher_tag INT32 FIELD)
create table grades(grade_tag STRING TAG, course_tag INT32 FIELD, student_tag INT32 FIELD, score INT32 FIELD)
insert into students(time,region,student_tag,name,genders,date_of_birth) values(1,'haidian',1,'Lucy','女','2015-10-10'),(2,'haidian',2,'Jack','男','2015-09-24'),(3,'chaoyang',3,'Sam','男','2014-07-20'),(4,'chaoyang',4,'Lily','女','2015-03-28'),(5,'xicheng',5,'Helen','女','2016-01-22'),(6,'changping',6,'Nancy','女','2017-12-20'),(7,'changping',7,'Mike','男','2016-11-22'),(8,'shunyi',8,'Bob','男','2016-05-12')
insert into teachers(time,region,teacher_tag,course_tag,age) values(1,'haidian',1001,10000001,25),(2,'haidian',1002,10000002,26),(3,'chaoyang',1003,10000003,28),(4,'chaoyang',1004,10000004,27),(5,'xicheng',1005,10000005,26)
insert into courses(time,course_tag,course_name,teacher_tag) values(1,10000001,'数学',1001),(2,10000002,'语文',1002),(3,10000003,'英语',1003),(4,10000004,'体育',1004),(5,10000005,'历史',1005)
insert into grades(time,grade_tag,course_tag,student_tag,score) values(1,1111,10000001,1,99),(2,1112,10000002,2,90),(3,1113,10000003,3,85),(4,1114,10000004,4,89),(5,1115,10000005,5,98),(6,1113,10000003,6,55),(7,1114,10000004,7,60),(8,1115,10000005,8,100),(9,1114,10000001,2,99),(10,1115,10000002,1,95)
create table tableA(device STRING TAG, value INT32 FIELD)
create table tableB(device STRING TAG, value INT32 FIELD)
create table tableC(device STRING TAG, value INT32 FIELD)
insert into tableA(time,device,value) values('2020-01-01 00:00:01.000', 'd1', 1)
insert into tableA(time,device,value) values('2020-01-01 00:00:03.000', 'd1', 3)
flush
insert into tableA(time,device,value) values('2020-01-01 00:00:05.000', 'd2', 5)
insert into tableA(time,device,value) values('2020-01-01 00:00:07.000', 'd2', 7)
flush
insert into tableB(time,device,value) values('2020-01-01 00:00:02.000', 'd1', 20)
insert into tableB(time,device,value) values('2020-01-01 00:00:03.000', 'd1', 30)
flush
insert into tableB(time,device,value) values('2020-01-01 00:00:03.000', 'd333', 333)
flush
insert into tableB(time,device,value) values('2020-01-01 00:00:04.000', 'd2', 40)
insert into tableB(time,device,value) values('2020-01-01 00:00:05.000', 'd2', 50)
create table tableD(device STRING TAG, value TIMESTAMP FIELD)
insert into tableD(time,device,value) values('2020-01-01 00:00:07.000', 'd2', '1970-01-01 00:00:00.000')
create table table6(device STRING TAG, s1 INT32 FIELD)
insert into table6 values(2,'d1',2)
delete from table6 where time >= 1
create table t1(device_id STRING TAG, code STRING TAG, s1 float)
create table t2(device_id STRING TAG, s2 float)
select time, device, attr2, num, str from table0 order by time, device
select num, str, attr2 from table0 order by device, level, time
select time, device, num, str from table0 where attr2 = 'd' order by time,device
select "time", "device", "level", "attr1", "attr2", "num", "bignum", "floatnum", "str", "bool" from table0 order by attr1, level desc, time asc offset 5 limit 5
select time,level,attr1,device,num from table0 order by level asc, attr1 desc nulls first, device desc, time asc
select time,level,attr1,device,num from table0 as t order by level asc, t.attr1 desc nulls first, t.device desc, time asc
select level,cast(num+floatNum as int32) as sum,attr1,device,time from table0 order by level asc, cast(num+floatNum as int32) asc, attr1 desc, device asc
select time,level,attr1,device,num,date from table0 order by time desc,device desc limit 5
select level,attr1,device,num,date from table0 order by attr2 desc,time limit 6
select time,level,attr2,str from table0 order by num+1,attr1 limit 6
select time,level,coalesce(attr2, 'CCC', 'DDD') as coalesce_attr2,str from table0 order by num+1,attr1 limit 6
SELECT time, level, device, add_num FROM ( SELECT time, level, device, substring(str, 2) as cast_str, attr2, bignum, num+1 as add_num FROM table0 WHERE num>1 ORDER BY level DESC, time, device LIMIT 12 ) ORDER BY DEVICE,time OFFSET 1 LIMIT 6
select count(num) as count_num, count(*) as count_star, avg(num) as avg_num, count(num) as count_num, count(attr2) as count_attr2, avg(num) as avg_num, count(device) as count_device, count(attr1) as count_attr1, count(device) as count_device, round(avg(floatnum)) as avg_floatnum, count(date) as count_date, count(time) as count_time, count(*) as count_star from table0
select count(num) as count_num, count(1) as count_star, avg(num) as avg_num, count(num) as count_num, count(attr2) as count_attr2, avg(num) as avg_num, count(device) as count_device, count(attr1) as count_attr1, count(device) as count_device, round(avg(floatnum)) as avg_floatnum, count(date) as count_date, count(time) as count_time, count(1) as count_star from table0
select count(num) as count_num, count(*) as count_star, avg(num) as avg_num, count(num) as count_num, count(attr2) as count_attr2, avg(num) as avg_num, count(device) as count_device, count(attr1) as count_attr1, count(device) as count_device, round(avg(floatnum)) as avg_floatnum, count(date) as count_date, count(time) as count_time, count(*) as count_star from table0 where time<200 and num>1
select count(num) as count_num, count(1) as count_star, avg(num) as avg_num, count(num) as count_num, count(attr2) as count_attr2, avg(num) as avg_num, count(device) as count_device, count(attr1) as count_attr1, count(device) as count_device, round(avg(floatnum)) as avg_floatnum, count(date) as count_date, count(time) as count_time, count(1) as count_star from table0 where time<200 and num>1
select count(num) as count_num, avg(num) as avg_num, count(num) as count_num, count(attr2) as count_attr2, avg(num) as avg_num, count(device) as count_device, count(attr1) as count_attr1, count(device) as count_device, round(avg(floatnum)) as avg_floatnum, count(date) as count_date, count(level) as count_level,count(time) as count_time, count(*) as count_star from table1 where device != 'd11' or device is null
SELECT count(num+1) from table0
select count(*),count(t1) from (select avg(num+1) as t1 from table0)
select count(1),count(t1) from (select avg(num+1) as t1 from table0)
select count(*) as count_star from table0
select count(1) as count_star from table0
select count(*) as count_star from (select count(*) from table0)
select count(1) as count_star from (select count(1) from table0)
select count(*) as count_star from (select count(*), avg(num) from table0)
select count(1) as count_star from (select count(1), avg(num) from table0)
select count_star + avg_num as sum from (select count(*) as count_star, avg(num) as avg_num from table0)
select count_star + avg_num as sum from (select count(1) as count_star, avg(num) as avg_num from table0)
select count(*) from (select device from table0 group by device, level)
select count(1) from (select device from table0 group by device, level)
select device, level, count(num) as count_num, count(*) as count_star, count(device) as count_device, count(date) as count_date, count(attr1) as count_attr1, count(attr2) as count_attr2, count(time) as count_time, sum(num) as sum_num from table0 group by device,level order by device, level
select device, level, count(num) as count_num, count(1) as count_star, count(device) as count_device, count(date) as count_date, count(attr1) as count_attr1, count(attr2) as count_attr2, count(time) as count_time, sum(num) as sum_num from table0 group by device,level order by device, level
select device, count(num) as count_num, count(*) as count_star, count(device) as count_device, count(date) as count_date, count(attr1) as count_attr1, count(attr2) as count_attr2, count(time) as count_time, sum(num) as sum_num from table0 where device='d1' and level='l1' group by device order by device
select device, count(num) as count_num, count(1) as count_star, count(device) as count_device, count(date) as count_date, count(attr1) as count_attr1, count(attr2) as count_attr2, count(time) as count_time, sum(num) as sum_num from table0 where device='d1' and level='l1' group by device order by device
select device,level from table0 group by device,level order by device,level
select device,level,attr1,date_bin(1d,time) as bin from table0 group by 4,device,level,attr1 order by device,level,attr1,bin
select attr1,attr2 from table0 group by attr1,attr2 order by attr1,attr2
select device, level, date_bin(1y, time) as bin,count(num) as count_num, count(*) as count_star, count(device) as count_device, count(date) as count_date, count(attr1) as count_attr1, count(attr2) as count_attr2, count(time) as count_time, avg(num) as avg_num from table0 group by 3, device, level order by device, level, bin
select device, level, date_bin(1y, time) as bin,count(num) as count_num, count(1) as count_star, count(device) as count_device, count(date) as count_date, count(attr1) as count_attr1, count(attr2) as count_attr2, count(time) as count_time, avg(num) as avg_num from table0 group by 3, device, level order by device, level, bin
select device, level, date_bin(1d, time) as bin,count(num) as count_num, count(*) as count_star, count(device) as count_device, count(date) as count_date, count(attr1) as count_attr1, count(attr2) as count_attr2, count(time) as count_time, avg(num) as avg_num from table0 group by 3, device, level order by device, level, bin
select device, level, date_bin(1d, time) as bin,count(num) as count_num, count(1) as count_star, count(device) as count_device, count(date) as count_date, count(attr1) as count_attr1, count(attr2) as count_attr2, count(time) as count_time, avg(num) as avg_num from table0 group by 3, device, level order by device, level, bin
select device, level, date_bin(1s, time) as bin,count(num) as count_num, count(*) as count_star, count(device) as count_device, count(date) as count_date, count(attr1) as count_attr1, count(attr2) as count_attr2, count(time) as count_time, avg(num) as avg_num from table0 group by 3, device, level order by device, level, bin
select device, level, date_bin(1s, time) as bin,count(num) as count_num, count(1) as count_star, count(device) as count_device, count(date) as count_date, count(attr1) as count_attr1, count(attr2) as count_attr2, count(time) as count_time, avg(num) as avg_num from table0 group by 3, device, level order by device, level, bin
select date_bin(1d, time) as bin from table0 where device='d1' and level='l2' group by 1
select date_bin(1s, time) as bin,count(num) as count_num, count(*) as count_star, count(device) as count_device, count(date) as count_date, count(attr1) as count_attr1, count(attr2) as count_attr2, count(time) as count_time, avg(num) as avg_num from table0 where device='d1' and level='l2' group by 1
select date_bin(1s, time) as bin,count(num) as count_num, count(1) as count_star, count(device) as count_device, count(date) as count_date, count(attr1) as count_attr1, count(attr2) as count_attr2, count(time) as count_time, avg(num) as avg_num from table0 where device='d1' and level='l2' group by 1
select date_bin(40ms,time), first(time) from table1 where device='d11' group by 1
select count(num) as count_num, count(*) as count_star, count(device) as count_device, count(date) as count_date, count(attr1) as count_attr1, count(attr2) as count_attr2, count(time) as count_time, sum(num) as sum_num,avg(num) as avg_num from table0 where time=32
select count(num) as count_num, count(1) as count_star, count(device) as count_device, count(date) as count_date, count(attr1) as count_attr1, count(attr2) as count_attr2, count(time) as count_time, sum(num) as sum_num,avg(num) as avg_num from table0 where time=32
select count(num) as count_num, count(*) as count_star, count(device) as count_device, count(date) as count_date, count(attr1) as count_attr1, count(attr2) as count_attr2, count(time) as count_time, sum(num) as sum_num,avg(num) as avg_num from table0 where time=32 or time=1971-04-27T01:46:40.000+08:00
select count(num) as count_num, count(1) as count_star, count(device) as count_device, count(date) as count_date, count(attr1) as count_attr1, count(attr2) as count_attr2, count(time) as count_time, sum(num) as sum_num,avg(num) as avg_num from table0 where time=32 or time=1971-04-27T01:46:40.000+08:00
select device, level, count(num) as count_num, count(*) as count_star, count(device) as count_device, count(date) as count_date, count(attr1) as count_attr1, count(attr2) as count_attr2, count(time) as count_time, sum(num) as sum_num,avg(num) as avg_num from table0 where time=32 group by device, level order by device, level
select device, level, count(num) as count_num, count(1) as count_star, count(device) as count_device, count(date) as count_date, count(attr1) as count_attr1, count(attr2) as count_attr2, count(time) as count_time, sum(num) as sum_num,avg(num) as avg_num from table0 where time=32 group by device, level order by device, level
select device, level, count(num) as count_num, count(*) as count_star, count(device) as count_device, count(date) as count_date, count(attr1) as count_attr1, count(attr2) as count_attr2, count(time) as count_time, sum(num) as sum_num,avg(num) as avg_num from table0 where time=32 or time=1971-04-27T01:46:40.000+08:00 group by device, level order by device, level
select device, level, count(num) as count_num, count(1) as count_star, count(device) as count_device, count(date) as count_date, count(attr1) as count_attr1, count(attr2) as count_attr2, count(time) as count_time, sum(num) as sum_num,avg(num) as avg_num from table0 where time=32 or time=1971-04-27T01:46:40.000+08:00 group by device, level order by device, level
select device, level, date_bin(1d, time) as bin, count(num) as count_num, count(*) as count_star, count(device) as count_device, count(date) as count_date, count(attr1) as count_attr1, count(attr2) as count_attr2, count(time) as count_time, sum(num) as sum_num,avg(num) as avg_num from table0 where time=32 group by 3, device, level order by device, level
select device, level, date_bin(1d, time) as bin, count(num) as count_num, count(1) as count_star, count(device) as count_device, count(date) as count_date, count(attr1) as count_attr1, count(attr2) as count_attr2, count(time) as count_time, sum(num) as sum_num,avg(num) as avg_num from table0 where time=32 group by 3, device, level order by device, level
select device, level, date_bin(1d, time) as bin, count(num) as count_num, count(*) as count_star, count(device) as count_device, count(date) as count_date, count(attr1) as count_attr1, count(attr2) as count_attr2, count(time) as count_time, sum(num) as sum_num,avg(num) as avg_num from table0 where time=32 or time=1971-04-27T01:46:40.000+08:00 group by 3, device, level order by device, level
select device, level, date_bin(1d, time) as bin, count(num) as count_num, count(1) as count_star, count(device) as count_device, count(date) as count_date, count(attr1) as count_attr1, count(attr2) as count_attr2, count(time) as count_time, sum(num) as sum_num,avg(num) as avg_num from table0 where time=32 or time=1971-04-27T01:46:40.000+08:00 group by 3, device, level order by device, level
select count(*), count(num), sum(num) from table0 where device='d_not_exist'
select count(1), count(num), sum(num) from table0 where device='d_not_exist'
select count(*), count(num), sum(num) from table0 where device='d_not_exist1' or device='d_not_exist2'
select count(1), count(num), sum(num) from table0 where device='d_not_exist1' or device='d_not_exist2'
select count(*), count(num), sum(num) from table0 where time>2100-04-26T18:01:40.000
select count(*), count(num+1), sum(num) from table0 where time>2100-04-26T18:01:40.000
select count(num),sum(num) from table1 where time=0
select last(time),last(device),last(level),last(attr1),last(attr2),last(num),last(bignum),last(floatnum),last(str),last(bool),last(date),last(blob),last(ts),last(stringv) from table0 where device='d1' and level='l4'
select first(time),first(device),first(level),first(attr1),first(attr2),first(num),first(bignum),first(floatnum),first(str),first(bool),first(date),first(blob),first(ts),first(stringv) from table0 where device='d1' and level='l4'
select max(time),max(device),max(level),max(attr1),max(attr2),max(num),max(bignum),max(floatnum),max(str),max(bool),max(date),max(blob),max(ts),max(stringv),max(doubleNum),min(time),min(device),min(level),min(attr1),min(attr2),min(num),min(bignum),min(floatnum),min(str),min(bool),min(date),min(blob),min(ts),min(stringv),min(doubleNum) from table0
select max(time),max(device),max(level),max(attr1),max(attr2),max(num),max(bignum),max(floatnum),max(date),max(ts),max(stringv),max(doubleNum),min(time),min(device),min(level),min(attr1),min(attr2),min(num),min(bignum),min(floatnum),min(date),min(ts),min(stringv),min(doubleNum) from table0
select device,level,max(num),max(bignum),max(floatnum),min(num),min(bignum),min(floatnum) from table0 group by device,level order by device,level
select device,level,max(num),max(bignum),max(floatnum),min(num),min(bignum),min(floatnum),max(str),min(str),max(bool),min(bool),count(num+1) from table0 group by device,level order by device,level
select last_by(time,time),last_by(device,time),last_by(level,time),last_by(attr1,time),last_by(attr2,time),last_by(num,time),last_by(bignum,time),last_by(floatnum,time),last_by(str,time),last_by(bool,time),last_by(date,time),last_by(ts,time),last_by(stringv,time) from table0 where device='d2'
select last_by(time,time),last_by(device,time),last_by(level,time),last_by(attr1,time),last_by(attr2,time),last_by(num,time),last_by(bignum,time),last_by(floatnum,time),last_by(str,time),last_by(bool,time),last_by(date,time),last_by(ts,time),last_by(stringv,time),last_by(blob,time) from table0 where device='d2'
select last_by(time,time),last_by(time,device),last_by(time,level),last_by(time,attr1),last_by(time,attr2),last_by(time,num),last_by(time,bignum),last_by(time,floatnum),last_by(time,str),last_by(time,bool),last_by(time,date),last_by(time,ts),last_by(time,stringv) from table0 where device='d2'
select last_by(time,time),last_by(time,device),last_by(time,level),last_by(time,attr1),last_by(time,attr2),last_by(time,num),last_by(time,bignum),last_by(time,floatnum),last_by(time,str),last_by(time,bool),last_by(time,date),last_by(time,ts),last_by(time,stringv),last_by(time,blob) from table0 where device='d2'
select last_by(time,time),last_by(device,time),last_by(level,time),last_by(attr1,time),last_by(attr2,time),last_by(num,time),last_by(bignum,time),last_by(floatnum,time),last_by(str,time),last_by(bool,time),last_by(date,time),last_by(ts,time),last_by(stringv,time),last_by(time,time),last_by(time,device),last_by(time,level),last_by(time,attr1),last_by(time,attr2),last_by(time,num),last_by(time,bignum),last_by(time,floatnum),last_by(time,str),last_by(time,bool),last_by(time,date),last_by(time,ts),last_by(time,stringv) from table0 where device='d2'
select first_by(time,time),first_by(device,time),first_by(level,time),first_by(attr1,time),first_by(attr2,time),first_by(num,time),first_by(bignum,time),first_by(floatnum,time),first_by(str,time),first_by(bool,time),first_by(date,time),first_by(ts,time),first_by(stringv,time) from table0 where device='d2' and time>80
select first_by(time,time),first_by(time,device),first_by(time,level),first_by(time,attr1),first_by(time,attr2),first_by(time,num),first_by(time,bignum),first_by(time,floatnum),first_by(time,str),first_by(time,bool),first_by(time,date),first_by(time,ts),first_by(time,stringv) from table0 where device='d2' and time>80
select last_by(time,num+1),last_by(num+1,time),last_by(num+1,floatnum+1) from table0
select max_by(time,floatnum),min_by(time,floatnum),max_by(time,date),min_by(time,date),max_by(time,floatnum),min_by(time,floatnum),max_by(time,ts),min_by(time,ts),max_by(time,stringv),min_by(time,stringv) from table0
select max_by(time,blob),max_by(device,blob),max_by(level,blob),max_by(attr1,blob),max_by(attr2,blob),max_by(num,blob),max_by(bignum,blob),max_by(floatnum,blob),max_by(str,blob),max_by(bool,blob),max_by(date,blob),max_by(blob,blob),max_by(ts,blob),max_by(stringv,blob),max_by(doubleNum,blob),min_by(time,blob),min_by(device,blob),min_by(level,blob),min_by(attr1,blob),min_by(attr2,blob),min_by(num,blob),min_by(bignum,blob),min_by(floatnum,blob),min_by(str,blob),min_by(bool,blob),min_by(date,blob),min_by(blob,blob),min_by(ts,blob),min_by(stringv,blob),min_by(doubleNum,blob) from table0
select extreme(num),extreme(bignum),extreme(floatnum) from table0
select max_by(time,str),min_by(time,str),max_by(time,bool),min_by(time,bool),count(num+1) from table0 group by device,level order by device,level
select mode(time),mode(device),mode(level),mode(attr1),mode(attr2),mode(num),mode(bignum),mode(floatnum),mode(date),mode(str),mode(bool),mode(date),mode(ts),mode(stringv),mode(doublenum) from table0 where device='d2' and level='l4' and time=80
select mode(device),mode(level),mode(attr1),mode(attr2),mode(date),mode(bool),mode(date),mode(ts),mode(stringv),mode(doublenum) from table0 where device='d2' and level='l1'
select mode(stringv) from table0 where device='d2' and level='l1' and stringv is not null
select mode(time),mode(device),mode(level),mode(attr1),mode(attr2),mode(num),mode(bignum),mode(floatnum),mode(date),mode(str),mode(bool),mode(date),mode(ts),mode(stringv),mode(doublenum),count(num+1) from table0 where device='d2' and level='l4' and time=80 group by device, level
select mode(device),mode(level),mode(attr1),mode(attr2),mode(date),mode(bool),mode(date),mode(ts),mode(stringv),mode(doublenum),count(num+1) from table0 where device='d2' and level='l1' group by device, level
select mode(stringv),count(num+1) from table0 where device='d2' and level='l1' and stringv is not null group by device, level
select round(variance(num),1),round(var_pop(num),1),round(var_samp(num),1),round(stddev(num),1),round(stddev_pop(num),1),round(stddev_samp(num),1), round(variance(floatnum),1),round(var_pop(floatnum),1),round(var_samp(floatnum),1),round(stddev(floatnum),1),round(stddev_pop(floatnum),1),round(stddev_samp(floatnum),1), round(variance(doublenum),1),round(var_pop(doublenum),1),round(var_samp(doublenum),1),round(stddev(doublenum),1),round(stddev_pop(doublenum),1),round(stddev_samp(doublenum),1) from table0 where device='d2' and level='l4'
select round(variance(num),1),round(var_pop(num),1),round(var_samp(num),1),round(stddev(num),1),round(stddev_pop(num),1),round(stddev_samp(num),1), round(variance(floatnum),1),round(var_pop(floatnum),1),round(var_samp(floatnum),1),round(stddev(floatnum),1),round(stddev_pop(floatnum),1),round(stddev_samp(floatnum),1), round(variance(doublenum),1),round(var_pop(doublenum),1),round(var_samp(doublenum),1),round(stddev(doublenum),1),round(stddev_pop(doublenum),1),round(stddev_samp(doublenum),1), count(num+1) from table0 where device='d2' and level='l4' group by device, level
select round(variance(num),1),round(var_pop(num),1),round(var_samp(num),1),round(stddev(num),1),round(stddev_pop(num),1),round(stddev_samp(num),1), round(variance(floatnum),1),round(var_pop(floatnum),1),round(var_samp(floatnum),1),round(stddev(floatnum),1),round(stddev_pop(floatnum),1),round(stddev_samp(floatnum),1), round(variance(doublenum),1),round(var_pop(doublenum),1),round(var_samp(doublenum),1),round(stddev(doublenum),1),round(stddev_pop(doublenum),1),round(stddev_samp(doublenum),1), count(num+1) from table0 group by device
select round(variance(num),1),round(var_pop(num),1),round(var_samp(num),1),round(stddev(num),1),round(stddev_pop(num),1),round(stddev_samp(num),1), round(variance(floatnum),1),round(var_pop(floatnum),1),round(var_samp(floatnum),1),round(stddev(floatnum),1),round(stddev_pop(floatnum),1),round(stddev_samp(floatnum),1), round(variance(doublenum),1),round(var_pop(doublenum),1),round(var_samp(doublenum),1),round(stddev(doublenum),1),round(stddev_pop(doublenum),1),round(stddev_samp(doublenum),1) from table0 group by device
SELECT t1.time as time, t1.device, t1.level, t1.num, t2.device, t2.attr2, t2.num, t2.str FROM table0 t1 JOIN table0 t2 ON t1.time = t2.time ORDER BY t1.time, t1.device, t2.device OFFSET 2 LIMIT 6
SELECT t1.time as time, t1.device, t1.level, t1.num, t2.device, t2.attr2, t2.num, t2.str FROM table0 t1, table0 t2 WHERE t1.time = t2.time ORDER BY t1.time, t1.device, t2.device OFFSET 2 LIMIT 6
SELECT time, t1.device, t1.level, t1.num, t2.device, t2.attr2, t2.num, t2.str FROM table0 t1 JOIN table0 t2 USING(time) ORDER BY time, t1.device, t2.device OFFSET 2 LIMIT 6
SELECT t2.time,t1.device, t1.level, t1_num_add, t2.device, t2.attr2, t2.num, t2.str FROM (SELECT *,num+1 as t1_num_add FROM table0 WHERE TIME>=80 AND level!='l1' AND cast(num as double)>0) t1 JOIN (SELECT * FROM table0 WHERE TIME<=31536001000 AND floatNum<1000 AND device in ('d1','d2')) t2 ON t1.time = t2.time ORDER BY t1.time, t1.device, t2.device LIMIT 20
SELECT t2.time,t1.device, t1.level, t1_num_add, t2.device, t2.attr2, t2.num, t2.str FROM (SELECT *,num+1 as t1_num_add FROM table0) t1 JOIN (SELECT * FROM table0) t2 ON t1.time = t2.time WHERE t1.TIME>=80 AND cast(t1.num as double)>0 AND t1.level!='l1' AND t2.time<=31536001000 AND t2.floatNum<1000 AND t2.device in ('d1','d2') ORDER BY t1.time, t1.device, t2.device LIMIT 20
SELECT t2.time,t1.device, t1.level, t1_num_add, t2.device, t2.attr2, t2.num, t2.str FROM (SELECT *,num+1 as t1_num_add FROM table0 WHERE time>=80) t1 JOIN (SELECT * FROM table0 WHERE floatNum<1000) t2 ON t1.time = t2.time WHERE cast(t1.num as double)>0 AND t1.level!='l1' AND t2.time<=31536001000 AND t2.device in ('d1','d2') ORDER BY t1.time, t1.device, t2.device LIMIT 20
SELECT t2.time,t1.device, t1.level, t1_num_add, t2.device, t2.attr2, t2.num, t2.str FROM (SELECT *,num+1 as t1_num_add FROM table0 WHERE TIME>=80 AND level!='l1' AND cast(num as double)>0) t1, (SELECT * FROM table0 WHERE TIME<=31536001000 AND floatNum<1000 AND device in ('d1','d2')) t2 WHERE t1.time = t2.time ORDER BY t1.time, t1.device, t2.device LIMIT 20
SELECT t2.time,t1.device, t1.level, t1_num_add, t2.device, t2.attr2, t2.num, t2.str FROM (SELECT *,num+1 as t1_num_add FROM table0) t1, (SELECT * FROM table0) t2 WHERE t1.time=t2.time AND t1.TIME>=80 AND cast(t1.num as double)>0 AND t1.level!='l1' AND t2.time<=31536001000 AND t2.floatNum<1000 AND t2.device in ('d1','d2') ORDER BY t1.time, t1.device, t2.device LIMIT 20
SELECT t2.time,t1.device, t1.level, t1_num_add, t2.device, t2.attr2, t2.num, t2.str FROM (SELECT *,num+1 as t1_num_add FROM table0 WHERE time>=80) t1, (SELECT * FROM table0 WHERE floatNum<1000) t2 WHERE t1.time=t2.time AND cast(t1.num as double)>0 AND t1.level!='l1' AND t2.time<=31536001000 AND t2.device in ('d1','d2') ORDER BY t1.time, t1.device, t2.device LIMIT 20
SELECT time, t1.device, t1.level, t1_num_add, t2.device, t2.attr2, t2.num, t2.str FROM (SELECT *,num+1 as t1_num_add FROM table0 WHERE time>=80) t1 JOIN (SELECT * FROM table0 WHERE floatNum<1000) t2 USING(time) WHERE cast(t1.num as double)>0 AND t1.level!='l1' AND time<=31536001000 AND t2.device in ('d1','d2') ORDER BY time, t1.device, t2.device LIMIT 20
select s.time, s.student_tag as s_tag, s.name as s_name, s.date_of_birth as s_birth, t.teacher_tag as t_tag, t.course_tag as t_c_tag, c.course_name as c_name, g.grade_tag as g_tag, g.score as score from students s, teachers t, courses c, grades g where s.time=t.time AND c.time=g.time AND s.time=c.time order by s.student_tag, t.teacher_tag, c.course_tag,g.grade_tag
select s.region, s.name, t.teacher_tag, c.course_name, g.score from students s, teachers t, courses c, grades g where s.time=c.time and c.time=g.time and t.teacher_tag = 1005 limit 1
SELECT t1.time, t1.device as device1, t1.value as value1, t2.device as device2, t2.value as value2 FROM tableA t1 JOIN tableB t2 ON t1.time = t2.time order by t1.time, device1, device2
SELECT t1.time, t1.device as device1, t1.value as value1, t2.device as device2, t2.value as value2 FROM tableA t1, tableB t2 where t1.time = t2.time and t1.device = t2.device order by t1.time
SELECT t1.time, t1.device as device1, t1.value as value1, t2.device as device2, t2.value as value2 FROM tableA t1 cross join tableB t2 where t1.time = t2.time and t1.device = t2.device order by t1.time
SELECT t1.time, t1.device as device1, t1.value as value1, t2.device as device2, t2.value as value2 FROM tableA t1 JOIN tableB t2 ON t1.time = t2.time and t1.device = t2.device order by t1.time
SELECT time, device, t1.value as value1, t2.value as value2 FROM tableA t1 JOIN tableB t2 USING(time, device) ORDER BY time
select t0.device, t1.device, t0.num, t1.num, t0.floatnum, t1.floatnum from table0 t0 join table1 t1 on t0.device=t1.device AND t0.attr2=t1.attr2 AND t0.num>t1.num AND t0.floatnum>t1.floatnum ORDER BY t0.device,t1.device,t0.num,t1.num
select t1.time as time1, t2.time as time2, t1.device as device1, t2.device as device2 from tablea t1 join tableb t2 on cast(substring(t1.device,2) as int32) = cast(substring(t2.device,2) as int32)+1 order by time1,time2,device1,device2
select t0.attr1,t0.attr2 from table0 t0 join table1 t1 on t0.attr1=t1.attr1 AND t0.attr2=t1.attr2
select level, attr1, device, attr2, last_by(time,time),last_by(device,time),last_by(level,time),last_by(attr1,time),last_by(attr2,time),last(time),last_by(num,time),last_by(bignum,time),last_by(floatnum,time),last_by(time,time),last_by(device,time),last_by(num,time) from table0 group by attr1, device, attr2, level order by device,level,attr1,attr2
select level, attr1, device, attr2, last_by(time,time),last_by(device,time),last_by(level,time),last_by(attr1,time),last_by(attr2,time),last(time),last_by(num,time),last_by(bignum,time),last_by(floatnum,time),last_by(time,time),last_by(device,time),last_by(num,time) from table0 where time<1971-04-26T17:46:40.000 group by attr1, device, attr2, level order by device,level,attr1,attr2
select level, attr1, device, attr2, last_by(time,time),last_by(device,time),last_by(level,time),last_by(attr1,time),last_by(attr2,time),last(time),last_by(num,time),last_by(bignum,time),last_by(floatnum,time),last_by(time,time),last_by(device,time),last_by(num,time) from table0 where time>1971-04-26T17:46:40.000 group by attr1, device, attr2, level order by device,level,attr1,attr2
select last(time),last(device),last(level),last(attr1),last(attr2),last_by(time,num),last_by(time,bignum),last_by(time,floatnum) from table0 where device='d2' and time>1971-04-26T17:46:40.000
select level, attr1, device, attr2, last(time),last(device),last(level),last(attr1),last(attr2),last_by(time,num),last_by(time,bignum),last_by(time,floatnum) from table0 where time>1971-04-26T17:46:40.000 group by attr1, device, attr2, level order by device,level,attr1,attr2
select last(time), last(s1) from table6
select last(time), last(s1) from table6 group by device
select table0.time,table0.device,table0.level,table1.time,table1.device,table1.level from table0 asof join table1 on table0.time>table1.time order by table0.device,table0.level,table0.time,table1.device,table1.level limit 10
select table0.time,table0.device,table0.level,table1.time,table1.device,table1.level from table0 asof join table1 on table0.time>=table1.time+1 order by table0.device,table0.level,table0.time,table1.device,table1.level limit 10
select table0.time,table0.device,table0.level,table1.time,table1.device,table1.level from table0 asof join table1 on table0.device=table1.device and table1.level=table0.level and table0.time>table1.time order by table0.device,table0.level,table0.time,table1.device,table1.level
select table0.time,table0.device,table0.level,table1.time,table1.device,table1.level from table0 asof join table1 on table0.device=table1.device and table1.level=table0.level and table0.time>=table1.time+1 order by table0.device,table0.level,table0.time,table1.device,table1.level
select table0.time,table0.device,table0.level,table1.time,table1.device,table1.level from table0 asof join table1 on table0.time<table1.time order by table0.device,table0.level,table0.time,table1.device,table1.level limit 10
select table0.time,table0.device,table0.level,table1.time,table1.device,table1.level from table0 asof join table1 on table0.time<=table1.time-1 order by table0.device,table0.level,table0.time,table1.device,table1.level limit 10
select table0.time,table0.device,table0.level,table1.time,table1.device,table1.level from table0 asof join table1 on table0.device=table1.device and table1.level=table0.level and table0.time<table1.time order by table0.device,table0.level,table0.time,table1.device,table1.level
select table0.time,table0.device,table0.level,table1.time,table1.device,table1.level from table0 asof join table1 on table0.device=table1.device and table1.level=table0.level and table0.time<=table1.time-1 order by table0.device,table0.level,table0.time,table1.device,table1.level
select table0.time,table0.device,table0.level,table1.time,table1.device,table1.level from table0 asof left join table1 on table0.time>table1.time order by table0.device,table0.level,table0.time,table1.device,table1.level limit 10
select table0.time,table0.device,table0.level,table1.time,table1.device,table1.level from table0 asof left join table1 on table0.time>=table1.time+1 order by table0.device,table0.level,table0.time,table1.device,table1.level limit 10
select table0.time,table0.device,table0.level,table1.time,table1.device,table1.level from table0 asof left join table1 on table0.device=table1.device and table1.level=table0.level and table0.time>table1.time order by table0.device,table0.level,table0.time,table1.device,table1.level limit 10
select table0.time,table0.device,table0.level,table1.time,table1.device,table1.level from table0 asof left join table1 on table0.device=table1.device and table1.level=table0.level and table0.time>=table1.time+1 order by table0.device,table0.level,table0.time,table1.device,table1.level limit 10
select table0.time,table0.device,table0.level,table1.time,table1.device,table1.level from table0 asof left join table1 on table0.time<table1.time order by table0.device,table0.level,table0.time,table1.device,table1.level limit 10
select table0.time,table0.device,table0.level,table1.time,table1.device,table1.level from table0 asof left join table1 on table0.time<=table1.time-1 order by table0.device,table0.level,table0.time,table1.device,table1.level limit 10
select table0.time,table0.device,table0.level,table1.time,table1.device,table1.level from table0 asof left join table1 on table0.device=table1.device and table1.level=table0.level and table0.time<table1.time order by table0.device,table0.level,table0.time,table1.device,table1.level limit 10
select table0.time,table0.device,table0.level,table1.time,table1.device,table1.level from table0 asof left join table1 on table0.device=table1.device and table1.level=table0.level and table0.time<=table1.time-1 order by table0.device,table0.level,table0.time,table1.device,table1.level limit 10
select * from table0 t0 full join table1 t1 on t0.num>t1.num
select * from table0 t0 full join table1 t1 on t0.num!=t1.num
select * from table0 t0 full join table1 t1 on t0.device=t1.device AND t0.num>t1.num
select * from table0 t0 full join table1 t1 on t0.device=t1.device OR t0.num>t1.num
select * from table0 t0 full join table1 t1 on t0.device=t1.device OR t0.time=t1.time
select * from table0 t0 full join table1 t1 on t0.time=4000
select * from table0 t0 left join table1 t1 on t0.time=4000
select * from table0 t0 right join table1 t1 on t0.time=4000
select * from table0 asof (tolerance 1s) left join table1 on table0.time<=table1.time
select * from table0 asof right join table1 on table0.time<=table1.time
select * from table0 asof full join table1 on table0.time<=table1.time
select * from (select date_bin(1ms,time) as date,count(*)from table0 group by date_bin(1ms,time)) t0 join (select date_bin(1ms,time) as date,count(*)from table1 where time=0 group by date_bin(1ms,time)) t1 on t0.date = t1.date
select last(value),first(value),last_by(value,time),first_by(value,time),max(value),min(value) from tableD
select t1.code,date_bin(15m, t2.time),t2.device_id,last(t2.s2) from t1, t2 where t1.device_id = t2.device_id group by t1.code,date_bin(15m, t2.time),t2.device_id
select t1.code,date_bin(15m, t2.time),t2.device_id,last(t2.s2, t2.time) from t1, t2 where t1.device_id = t2.device_id group by t1.code,date_bin(15m, t2.time),t2.device_id
select t1.code,date_bin(15m, t2.time),t2.device_id,last(t2.s2, time) from t1, t2 where t1.device_id = t2.device_id group by t1.code,date_bin(15m, t2.time),t2.device_id
select last(1) from t1
select last(1,time) from t1
clear query cache on local
select last_by(num,time),last_by(bignum,time),last_by(floatnum,time) from table0 where device='d1' and level='l2' and time<1971-04-26T17:46:40.000
select last(time),last(device),last(level),last(attr1),last(attr2) from table0 where device='d1' and level='l2'
use db
