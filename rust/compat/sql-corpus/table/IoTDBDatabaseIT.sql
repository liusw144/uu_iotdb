create database test with (ttl='INF')
create database test
create database IF NOT EXISTS test
alter database test1 set properties ttl='INF'
alter database if exists test1 set properties ttl='INF'
alter database test set properties ttl=default
alter database test set properties need_last_cache=false
SHOW DATABASES
count databases
SHOW DATABASES DETAILS
use test
use test1
use test1 shouldn't succeed because test1 doesn't exist
drop database test
SHOW DATABASES
drop database test
drop database test shouldn't succeed because test doesn't exist
drop database IF EXISTS test
create database test_prop with (ttl=300, time_partition_interval=100000)
SHOW DATABASES
create database test_prop_2 with (non_exist_prop=DEFAULT)
create database 1test
create database "1test"
use "1test"
drop database "1test"
create database 1
create database "1"
use "1"
drop database "1"
create database a.b
create database thisDatabaseLengthIsPreciselySixtyFourThusItCanBeNormallyCreated
create database thisDatabaseLengthHasExceededSixtyFourThusItCantBeNormallyCreated
create database thisDatabaseLengthHasExceededSixtyFourThusItCantBeNormallyCreated shouldn't succeed because it's length has exceeded 64
create database test_show_create_db with (ttl=300, max_schema_region_group_num=DEFAULT, max_data_region_group_num=DEFAULT, time_partition_interval=100000)
show create database test_show_create_db
Create Database
create database need_cache_false with (need_last_cache=false)
create database need_cache_default
alter database need_cache_false set properties need_last_cache=true
alter database need_cache_false set properties need_last_cache=false
alter database need_cache_false set properties need_last_cache=default
create database need_cache_invalid with (need_last_cache=1)
create pipe test_show_create_pipe ('sink'='do-nothing-sink')
show create pipe test_show_create_pipe
SHOW DATABASES DETAILS
create database "````x."
create database "#"
create database "````x"
SHOW DATABASES
use "````x"
create table table0 (a tag, b attribute, c int32)
desc table0
desc "````x".table0
show tables
show tables from "````x"
insert into table0 (time, a, b, c) values(0, '1', '2', 3)
insert into "````x".table0 (time, a, b, c) values(1, '1', '2', 3)
select a, b, c from "````x".table0 where time = 0
show devices from table0
update "````x".table0 set b = '4'
show devices from table0
create user test 'password123456'
create pipe test ('sink'='do-nothing-sink')
create database information_schema
drop database information_schema
create table information_schema.tableA (time timestamp time)
alter table information_schema.tableA add column a id
alter table information_schema.tableA set properties ttl=default
update information_schema.tables set status='RUNNING'
use information_schema
show databases
show tables
desc databases
desc tables
desc columns
desc queries
desc pipes
desc pipe_plugins
desc topics
desc subscriptions
desc services
desc views
desc functions
desc configurations
desc keywords
desc nodes
desc config_nodes
desc data_nodes
desc table_disk_usage
select * from regions
select * from topics
select * from subscriptions
select * from configurations
select * from nodes
select * from config_nodes
select * from data_nodes
select * from pipe_plugins
select * from table_disk_usage
select * from pipes
select distinct(function_type) from information_schema.functions
select * from information_schema.keywords where reserved > 0 limit 1
use information_schema
create database test
create table test.test (a tag, b attribute, c int32 comment 'turbine') comment 'test'
CREATE VIEW test.view_table (tag1 STRING TAG,tag2 STRING TAG,s11 INT32 FIELD,s3 INT32 FIELD FROM s2) RESTRICT WITH (ttl=100) AS root."a".**
select * from databases
show devices from tables where status = 'USING'
count devices from tables where status = 'USING'
select * from columns where table_name = 'queries' or database = 'test'
create pipe a2b with sink ('sink'='do-nothing-sink')
select id from pipes where creation_time > 0
select * from pipe_plugins where plugin_name = 'IOTDB-THRIFT-SINK'
select * from views
select distinct(function_type) from information_schema.functions
select value from information_schema.configurations where variable = 'TimestampPrecision'
select * from information_schema.keywords where reserved > 0 limit 1
select distinct(status) from information_schema.nodes
select count(*) from information_schema.config_nodes
select data_region_num from information_schema.data_nodes
create database test
use test
create table table1(id1 tag, s1 string)
insert into table1 values(0, 'd1', null), (1,'d1', 1)
create database root.test
alter database root.test WITH NEED_LAST_CACHE=false
SHOW DATABASES DETAILS root.test
alter database root.test WITH MAX_SCHEMA_REGION_GROUP_NUM=2, MAX_DATA_REGION_GROUP_NUM=3
insert into root.test.d1 (s1) values(1)
drop database root.test
use test
select * from table1
SHOW DATABASES DETAILS
create table table2(region_id STRING TAG, plant_id STRING TAG, color STRING ATTRIBUTE, temperature FLOAT FIELD, speed DOUBLE FIELD)
insert into table2(region_id, plant_id, color, temperature, speed) values(1, 1, 1, 1, 1)
create database test1
create database root.test
count databases
select count(*) from information_schema.databases
drop database test
show databases
create database db1
create database db2
count databases
select count(*) from information_schema.databases
create database test_max with(max_data_region_group_num=4)
create database test_max
alter database test_max set properties max_data_region_group_num=4
create user test 'password123456'
create database db
create pipe a2b with sink ('sink'='do-nothing-sink')
count databases
show databases
select * from information_schema.databases
GRANT SELECT ON DATABASE DB to user test
GRANT SELECT ON DATABASE information_schema to user test
REVOKE SELECT ON information_schema.tables from user test
count databases
SHOW DATABASES
alter database db set properties ttl=6600000
drop database db
GRANT DROP ON ANY to user test
drop database db
