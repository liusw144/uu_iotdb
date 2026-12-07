create database if not exists test
use test
CREATE TABLE sg10(tag1 string tag, s1 int64 field, s2 float field, s3 string field)
CREATE TABLE sg11(tag1 string tag, s1 int64 field, s2 float field, s3 string field)
insert into sg11(tag1,s1,s2,s3,time) values('aa',11,1.1,1,1),('aa2',21,2.1,2,2)
select tag1,s1,s2,s3,time from sg11 order by time
select tag1,s1,s2,s3,time from sg11 order by time
create database test1
insert into sg10(tag1,s1,time,s2) values('aa',1,1,1.1)
insert into sg10(tag1,s1,time,s2) values('aa',1,1,1.1),('bb',2,2,2.1)
drop database test1
create database test
CREATE TABLE sg10(tag1 string tag, s1 int64 field, s2 float field, s3 string field)
create database test
select * from sg10
create table sg1 (tag1 string tag, s1 int32 field)
insert into sg1(tag1,time,s1) values('d1',1,2)
flush
insert into sg1(tag1,time,s1) values('d1',2,2)
insert into sg1(tag1,time,s1) values('d1',604800001,2)
flush
create table sg211 (tag1 string tag,t1 STRING ATTRIBUTE, s1 FLOAT field)
create table sg211 (tag1 string tag,t1 STRING ATTRIBUTE, s1 FLOAT field)
create table sg211 (tag1 string tag,t1 STRING ATTRIBUTE, s1 FLOAT field)
create table sg211 (tag1 string tag,t1 STRING ATTRIBUTE, s1 FLOAT field)
create table sg211 (tag1 string tag,t1 STRING ATTRIBUTE, s1 FLOAT field)
select tag1,t1,s1 from sg211 order by time
create database test
CREATE TABLE tt (time TIMESTAMP TIME,d Blob FIELD,e date FIELD)
insert into tt(time,e,d) values(1,'2025-07-14',X'cafebabe')
select time,e,d from tt
