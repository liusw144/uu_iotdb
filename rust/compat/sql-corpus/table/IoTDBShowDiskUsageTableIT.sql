create database test
use test
create table t1(tag1 string tag, s0 int32 field, s1 int32 field)
create table t2(tag1 string tag, s0 int32 field, s1 int32 field)
create view v1(tag1 string tag, s0 int32 field, s1 int32 field) as root.test.**
insert into t1(time,tag1,s0,s1) values (-1,'d1',1,1)
flush
select * from information_schema.table_disk_usage where database = 'test'
select * from information_schema.table_disk_usage where database = 'test' limit 2
select * from information_schema.table_disk_usage where database = 'test' order by time_partition desc
select * from information_schema.table_disk_usage where database = 'test' and (time_partition < 0 or datanode_id >= 2)
select * from information_schema.table_disk_usage where database = 'test' order by time_partition desc limit 2
