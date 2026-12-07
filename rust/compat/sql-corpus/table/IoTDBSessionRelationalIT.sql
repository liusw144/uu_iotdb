CREATE DATABASE IF NOT EXISTS db1
CREATE DATABASE IF NOT EXISTS db2
CREATE DATABASE IF NOT EXISTS db3
DROP DATABASE IF EXISTS db1
DROP DATABASE IF EXISTS db2
DROP DATABASE IF EXISTS db3
CREATE DATABASE "db1"
CREATE DATABASE "db2"
USE "db1"
CREATE TABLE table10 (tag1 string tag, attr1 string attribute, m1 double field)
FLush
select * from db1.table10 order by time
USE "db1"
CREATE TABLE table1 (tag1 string tag, attr1 string attribute, m1 double field)
FLush
select * from table1 order by time
USE "db1"
create table all_null(color string tag, device_id string tag,city string attribute)
insert into all_null values(null,null,null,null)
drop table all_null
USE "db1"
create table wrong_time(color string tag, device_id string tag,city string attribute)
insert into wrong_time values('aa','bb','cc','dd')
insert into wrong_time values(1+1,'bb','cc','dd')
insert into wrong_time values(1.0,'bb','cc','dd')
insert into wrong_time values(true,'bb','cc','dd')
drop table wrong_time
USE "db1"
CREATE TABLE table1 (tag1 string tag, attr1 string attribute, m1 double field)
FLush
select * from table1 order by time
SET CONFIGURATION "enable_auto_create_schema"="false"
USE "db1"
CREATE TABLE table2_2 (tag1 string tag, attr1 string attribute, m1 double field)
INSERT INTO table2_2 (time, tag1, attr1, m1, m2) values (1, '1', '1', 1.0, 2.0)
CREATE TABLE partial_insert (s1 boolean)
insert into partial_insert(time, s1) values (10000,true),(20000,false),(35000,-1.5),(30000,-1),(40000,0),(50000,1),(60000,1.5),(70000,'string'),(80000,'1989-06-15'),(90000,638323200000)
select * from partial_insert order by time
SET CONFIGURATION "enable_auto_create_schema"="true"
SET CONFIGURATION "enable_auto_create_schema"="false"
USE "db1"
CREATE TABLE table4 (tag1 string tag, attr1 string attribute, m1 double field)
FLush
select * from table4 order by time
SET CONFIGURATION enable_partial_insert='false'
SET CONFIGURATION "enable_partial_insert"="true"
SET CONFIGURATION "enable_auto_create_schema"="true"
USE "db1"
CREATE TABLE table5 (tag1 string tag, attr1 string attribute, m1 double field)
FLush
select * from table5 order by time
USE "db1"
CREATE TABLE IF NOT EXISTS no_field (tag1 string tag)
Insert should fail
select * from no_field order by time
USE "db1"
CREATE TABLE IF NOT EXISTS field_wrong_type (tag1 string tag, f1 int32 field, f2 int32 field)
Insert should fail
select * from field_wrong_type order by time
USE "db1"
CREATE TABLE table5 (tag1 string tag, attr1 string attribute, m1 double field)
FLush
select * from table5 order by time
USE "db1"
CREATE TABLE table7 (tag1 string tag)
FLush
select * from table7 order by time
USE "db1"
FLush
select * from table6 order by time
USE "db1"
CREATE TABLE table8 (tag1 string tag)
select * from table8 order by time
FLush
select * from table8 order by time
USE "db1"
CREATE TABLE table9 (tag1 string tag, tag2 string tag, attr1 string attribute, m1 double field)
FLush
select * from table9 order by time
USE "db1"
CREATE TABLE table10 (tag1 string tag, attr1 string attribute, m1 double field)
FLush
select * from db1.table10 order by time
USE "db1"
CREATE TABLE table11 (tag1 string tag, attr1 string attribute, m1 double field)
USE "db2"
FLush
select * from db1.table11 order by time
USE "db1"
show tables from db1
USE "db2"
show tables from db2
USE "db1"
USE "db1"
USE "db1"
create table tb (a string tag, b string field)
insert into tb(a) values ('w')
USE "db1"
create table wrong_field_num (s1 int32, s2 int32, s3 int32)
insert into wrong_field_num(s1, s2, s3, time) values (1, 2, 3)
USE "db1"
insert into wrong_field_num(s1, s2, time, s3) values (1, 2, 3)
USE "db1"
insert into wrong_field_num(s1, s2, time) values (1, 2, 3, 4)
USE "db1"
SET CONFIGURATION enable_partial_insert='true'
SET CONFIGURATION enable_partial_insert='false'
USE "db1"
SET CONFIGURATION enable_partial_insert='true'
SET CONFIGURATION enable_partial_insert='false'
SET CONFIGURATION "enable_partial_insert"="true"
USE db1
USE db1
SET CONFIGURATION "enable_partial_insert"="true"
SET CONFIGURATION timestamp_precision_check_enabled='false'
USE db1
CREATE TABLE test_insert_min_max (id1 TAG, s1 INT32)
SELECT * FROM test_insert_min_max
FLUSH
SELECT * FROM test_insert_min_max
SET CONFIGURATION timestamp_precision_check_enabled='true'
USE db1
SET CONFIGURATION timestamp_precision_check_enabled='false'
SELECT * FROM load_min_max
SET CONFIGURATION timestamp_precision_check_enabled='false'
USE "db1"
FLush
create database if not exists db1
use db1
CREATE TABLE remove_attr_col (tag1 string tag, attr1 string attribute, m1 double field)
INSERT INTO remove_attr_col (time, tag1, attr1, m1) VALUES (10, 'tag:1', 'attr:10', 10.0)
CREATE DATABASE IF NOT EXISTS test
USE test
CREATE TABLE test_sql_ttl (s1 INT32)
ALTER TABLE test_sql_ttl SET PROPERTIES TTL=1
INSERT INTO test_sql_ttl (time, s1) VALUES (10, 1)
