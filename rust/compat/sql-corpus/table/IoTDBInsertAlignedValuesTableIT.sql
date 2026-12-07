create database t1
use "t1"
create table wf01 (tag1 string tag, status boolean field, temperature float field)
insert into wf01(tag1, time, status, temperature) values ('wt01', 4000, true, 17.1)
insert into wf01(tag1, time, status, temperature) values ('wt01', 5000, true, 20.1)
insert into wf01(tag1, time, status, temperature) values ('wt01', 6000, true, 22)
select time, status from wf01
select time, status, temperature from wf01
use "t1"
create table wf02 (tag1 string tag, status boolean field, temperature float field)
insert into wf02(tag1, time, status, temperature) values ('wt01', 4000, true, 17.1)
insert into wf02(tag1, time, status) values ('wt01', 5000, true)
insert into wf02(tag1, time, temperature) values ('wt01', 6000, 22)
select status from wf02
select time, status, temperature from wf02
use "t1"
create table wf03 (tag1 string tag, status boolean field, temperature float field)
insert into wf03(tag1, time, status, temperature) values ('wt01', 4000, true, 17.1)
insert into wf03(tag1, time, status) values ('wt01', 5000, true)
insert into wf03(tag1, time, temperature)values ('wt01', 5000, 20.1)
insert into wf03(tag1, time, temperature)values ('wt01', 6000, 22)
select time, status from wf03
select time, status, temperature from wf03
flush
select time, status from wf03
select time, status, temperature from wf03
use "t1"
create table sg3 (tag1 string tag, s2 double field, s1 double field)
insert into sg3(tag1,time,s2) values('d1',1,2)
insert into sg3(tag1,time,s1) values('d1',1,2)
select time, s1, s2 from sg3
flush
select time, s1, s2 from sg3
use "t1"
create table wf04 (tag1 string tag, status int32, temperature int32 field)
insert into wf04(tag1, time, status, temperature) values('wt01', 11000, 100)
use "t1"
create table wf05 (tag1 string tag, status int32, temperature int32 field)
insert into wf05(tag1, time, status, temperature) values('wt01', 11000, 100, 300, 400)
use "t1"
create table dev6 (tag1 string tag, latitude int32 field, longitude int32 field)
insert into dev6(tag1,time,latitude,longitude) values('GPS', 1,1.3,6.7)
use "t1"
create table wf07(tag1 string tag, s3 boolean field, status int32)
insert into wf07(tag1, time, s3, status, status) values('wt01', 100, true, 20.1, 20.2)
use "t1"
create table sg8 (tag1 string tag, s1 int32 field, s2 int32 field)
insert into sg8(tag1, time, s1, s2) values('d1', 10, 2, 2), ('d1', 11, 3, '3'), ('d1', 12,12.11,false)
use "t1"
create table sg9 (tag1 string tag, s98 int64 field, s99 int64 field)
insert into sg9(tag1, time, s98, s99) values('d1', 10, 2, 271840880000000000000000)
use "t1"
create table dev10 (tag1 string tag, s1 int32 field, s2 int32 field, s3 int32 field)
flush
select time, s3 from dev10
select time, s2 from dev10
select time, s1 from dev10
use "t1"
create table sg11 (tag1 string tag, s1 string field, s2 string field)
insert into sg11(tag1, time, s1, s2) values('d1', 1,'aa','bb')
insert into sg11(tag1, time, s1, s2) values('d1', 1,'aa','bb')
insert into sg11(tag1, time, s1, s2) values('d2', 1,'aa','bb')
flush
insert into sg11(tag1, time, s1, s2) values('d1', 1,'aa','bb')
use "t1"
create table sg12 (tag1 string tag, s1 int32 field, s2 int32 field)
insert into sg12(tag1, time, s1) values('tag1', 3,1)
insert into sg12(tag1, time, s1) values('tag1', 3,1)
insert into sg12(tag1, time, s1) values('tag1', 1,1)
insert into sg12(tag1, time, s1) values('tag1', 2,1)
insert into sg12(tag1, time, s2) values('tag1', 2,2)
insert into sg12(tag1, time, s2) values('tag1', 1,2)
insert into sg12(tag1, time, s2) values('tag1', 3,2)
insert into sg12(tag1, time, s3) values('tag1', 1,3)
insert into sg12(tag1, time, s3) values('tag1', 3,3)
select count(s1), count(s2), count(s3) from sg12
flush
select count(s1), count(s2), count(s3) from sg12
use "t1"
create table dev13 (tag1 string tag, s1 int32 field, s2 int32 field, s3 int32 field)
flush
select s3 from dev13
select s2 from dev13
select s1 from dev13
use "t1"
create table sg14 (tag1 string tag, s1 string field, s2 string field)
insert into sg14(tag1,time,s1,s2) values('d1',1,'test','test')
insert into sg14(tag1,time,s1,s2) values('d1',2,'test','test')
insert into sg14(tag1,time,s1,s2) values('d1',3,'test','test')
insert into sg14(tag1,time,s1,s2) values('d1',4,'test','test')
insert into sg14(tag1,time,s1,s3) values('d1',5,'test','test')
insert into sg14(tag1,time,s1,s2) values('d1',6,'test','test')
flush
insert into sg14(tag1,time,s1,s3) values('d1',7,'test','test')
