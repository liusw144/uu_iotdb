create database ln
USE "ln"
create table wf01 (tag1 string tag, temprature double field)
insert into wf01(tag1,time,temperature) values('wt01', 1509465600000,1.2)
insert into wf01(tag1,time,temperature) values('wt01', 1509465600001,2.3)
drop table wf01
create table wf01 (tag1 string tag, temprature double field)
insert into wf01(tag1,time,temperature) values('wt01', 1509465600002,3.4)
select * from wf01
create database ln
USE "ln"
create table wf01 (tag1 string tag, temprature double field)
insert into wf01(tag1,time,temperature) values('wt01', 1509465600000,1.2)
insert into wf01(tag1,time,temperature) values('wt01', 1509465600001,2.3)
drop table wf01
create table turbine (tag1 string tag, attr1 string attribute, attr2 string attribute, s1 boolean field, s2 float field)
create table wf01 (tag1 string tag, temprature double field)
insert into wf01(tag1,time,temperature) values('wt01', 1509465600002,3.4)
alter table turbine add column s3 boolean field
select * from wf01
describe turbine
