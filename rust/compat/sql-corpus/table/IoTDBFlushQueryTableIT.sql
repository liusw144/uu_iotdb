CREATE DATABASE test
USE "test"
CREATE TABLE vehicle (tag1 string tag, s0 int32 field)
insert into vehicle(tag1,time,s0) values('d0',1,101)
insert into vehicle(tag1,time,s0) values('d0',2,198)
insert into vehicle(tag1,time,s0) values('d0',100,99)
insert into vehicle(tag1,time,s0) values('d0',101,99)
insert into vehicle(tag1,time,s0) values('d0',102,80)
insert into vehicle(tag1,time,s0) values('d0',103,99)
insert into vehicle(tag1,time,s0) values('d0',104,90)
insert into vehicle(tag1,time,s0) values('d0',105,99)
insert into vehicle(tag1,time,s0) values('d0',106,99)
flush
insert into vehicle(tag1,time,s0) values('d0',2,10000)
insert into vehicle(tag1,time,s0) values('d0',50,10000)
insert into vehicle(tag1,time,s0) values('d0',1000,22222)
USE "test"
SELECT * FROM vehicle
CREATE DATABASE group1
CREATE DATABASE group2
CREATE DATABASE group3
CREATE TABLE vehicle (tag1 string tag, s1 int32 field, s2 float field, s3 string field)
FLUSH
FLUSH group1
FLUSH group2,group3
FLUSH group1 TRUE
FLUSH group2,group3 FALSE
SELECT * FROM vehicle
CREATE DATABASE nodatagroup1
CREATE DATABASE nodatagroup2
CREATE DATABASE nodatagroup3
FLUSH nodatagroup1
FLUSH nodatagroup2
FLUSH nodatagroup3
FLUSH nodatagroup1, nodatagroup2
CREATE DATABASE noexist_nodatagroup1
FLUSH noexist_nodatagroup1,notExistGroup1,notExistGroup2
create database db1
use db1
create table t2(s1 text field, s2 text field)
insert into t2(time,s2) values(2,'t1')
alter table t2 drop column s2
flush
insert into t2(time,s1) values(2,'t1')
