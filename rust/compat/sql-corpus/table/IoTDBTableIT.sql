create database test1
create database test2 with (ttl=3000000)
create table table1(region_id STRING TAG, plant_id STRING TAG, device_id STRING TAG, model STRING ATTRIBUTE, temperature FLOAT FIELD, humidity DOUBLE FIELD)
SHOW tables from test1
create table test1.table1(region_id STRING TAG, plant_id STRING TAG, device_id STRING TAG, model STRING ATTRIBUTE, temperature FLOAT FIELD, humidity DOUBLE FIELD) with (ttl=100, ttl=200, ttl=300)
create table test1.table1(time TIMESTAMP TIME COMMENT 'column_comment', region_id STRING TAG, plant_id STRING TAG, device_id TAG, model STRING ATTRIBUTE, temperature FLOAT FIELD, humidity DOUBLE) comment 'test' with (TTL='INF')
create table test1.table1(region_id STRING TAG, plant_id STRING TAG, device_id STRING TAG, model STRING ATTRIBUTE, temperature FLOAT FIELD, humidity DOUBLE FIELD)
use test2
SHOW tables details in test1
alter table test1.table1 rename to tableN
alter table if exists test_db.table1 rename column if exists model to modelType
alter table test1.table1 set properties ttl=1000000
alter table test1.nonExist set properties ttl=1000000
alter table if exists test1.nonExist set properties ttl=1000000
alter table test1.table1 set properties nonSupport=1000000
alter table test1.table1 set properties need_last_cache=false
SHOW tables details from test1
alter table test1.table1 set properties ttl=DEFAULT
SHOW tables from test1
create table if not exists test1.table1(region_id STRING TAG, plant_id STRING TAG, device_id STRING TAG, model STRING ATTRIBUTE, temperature FLOAT FIELD, humidity DOUBLE FIELD)
create table table2(region_id STRING TAG, plant_id STRING TAG, device_id STRING TAG, model STRING ATTRIBUTE, temperature FLOAT FIELD, humidity DOUBLE FIELD) with (UNKNOWN=3600000)
create table table2(region_id STRING TAG, plant_id STRING TAG, device_id STRING TAG, model STRING ATTRIBUTE, temperature FLOAT FIELD, humidity DOUBLE FIELD) with (TTL=null)
create table table2(region_id STRING TAG, plant_id STRING TAG, device_id STRING TAG, model STRING ATTRIBUTE, temperature FLOAT FIELD, humidity DOUBLE FIELD) with (TTL=-1)
create table table2(region_id TEXT TAG, plant_id STRING TAG, device_id STRING TAG, model STRING ATTRIBUTE, temperature FLOAT FIELD, humidity DOUBLE FIELD) with (TTL=3600000)
create table table2(region_id INT32 TAG, plant_id STRING TAG, device_id STRING TAG, model STRING ATTRIBUTE, temperature FLOAT FIELD, humidity DOUBLE FIELD) with (TTL=3600000)
create table table2(region_id STRING TAG, plant_id STRING TAG, device_id STRING TAG, model TEXT ATTRIBUTE, temperature FLOAT FIELD, humidity DOUBLE FIELD) with (TTL=3600000)
create table table2(region_id STRING TAG, plant_id STRING TAG, device_id STRING TAG, model DOUBLE ATTRIBUTE, temperature FLOAT FIELD, humidity DOUBLE FIELD) with (TTL=3600000)
create table table2(t1 TIMESTAMP TIME, region_id STRING TAG, plant_id STRING TAG, color STRING ATTRIBUTE, temperature FLOAT FIELD) with (TTL=6600000)
alter table table2 add column speed DOUBLE FIELD COMMENT 'fast'
show create table table2
alter table table2 add column speed DOUBLE FIELD
alter table table2 add column if not exists speed DOUBLE FIELD
alter table table3 add column speed DOUBLE FIELD
alter table if exists table3 add column speed DOUBLE FIELD
create table table3()
SHOW tables
alter database test2 set properties ttl=6600000
alter database test2 set properties ttl=DEFAULT
alter table table3 set properties ttl=1000000
alter table table3 set properties ttl=DEFAULT
SHOW tables
SHOW tables from test3
describe table1
describe test1.table1
desc table2
insert into table2(region_id, plant_id, color, temperature, speed) values(1, 1, 1, 1, 1)
alter table table2 drop column color
describe table2 details
describe table2 details
alter table table2 drop column speed
select color from table2
select speed from table2
alter table table2 drop column speed
alter table table2 drop column t1
alter table table2 add column speed double
select speed from table2
drop table table2
describe table2
create table table2(region_id STRING TAG, plant_id STRING TAG, color STRING ATTRIBUTE, temperature FLOAT FIELD, speed DOUBLE FIELD)
count devices from table2
insert into table2(region_id, plant_id, color, temperature, speed) values(1, 1, 1, 1, 1)
select * from table2
describe test3.table3
drop database test1
SHOW tables from test1
create table test1.test()
alter table test1.test add column a int32
alter table test1.test drop column a
alter table test1.test set properties ttl=default
desc test1.test
drop table test1.test
create table test100 (t1 time) with (ttl='INF')
create table test101 (t1 timestamp time)
show create table test100
create database root.need_cache_view_source
create timeseries root.need_cache_view_source.d1.s1 int32
create database need_cache_db with (need_last_cache=false)
create database need_cache_default_db
use need_cache_db
create table inherited_table(time timestamp time, device_id string tag, temperature float field)
create table override_table(time timestamp time, device_id string tag, temperature float field) with (need_last_cache=true)
create table explicit_false_table(time timestamp time, device_id string tag, temperature float field) with (need_last_cache=false)
show create table explicit_false_table
alter table inherited_table set properties need_last_cache=true
alter table inherited_table set properties need_last_cache=default
alter table override_table set properties need_last_cache=false
alter table override_table set properties need_last_cache=true
use need_cache_default_db
create table default_reset_table(time timestamp time, device_id string tag, temperature float field) with (need_last_cache=false)
alter table default_reset_table set properties need_last_cache=default
use need_cache_db
create view invalid_need_cache_view (tag1 string tag, s1 int32 field) restrict with (ttl=100, need_last_cache=false) as root.need_cache_view_source.**
create view explicit_view (tag1 string tag, s1 int32 field) restrict with (ttl=100) as root.need_cache_view_source.**
show create view explicit_view
alter view explicit_view set properties need_last_cache=false
create user test 'password123456'
create database db
use db
create table test (a tag, b attribute, c int32)
select * from db.test
select * from information_schema.tables where database = 'db'
select * from information_schema.columns where database = 'db'
GRANT SELECT ON db.test to user test
SHOW DATABASES
select * from db.test
GRANT DROP ON DATABASE DB to user test
use db
drop table test
create database db1
USE "db1"
CREATE DATABASE root.tv143_cmp_3
CREATE TIMESERIES root.`tv143_cmp_3`.`a b`.`d1`.s1 INT32
INSERT INTO root.`tv143_cmp_3`.`a b`.`d1`(time,s1) VALUES (1,10)
CREATE DATABASE tv143_cmp_3
USE tv143_cmp_3
CREATE VIEW v (device STRING TAG, value INT32 FIELD FROM s1) WITH (ttl='INF') AS root."`tv143_cmp_3`"."`a b`".**
SELECT value FROM v ORDER BY time
CREATE DATABASE root.show_create_view_source
CREATE TIMESERIES root.show_create_view_source.ab.d1.s1 INT32
INSERT INTO root.show_create_view_source.ab.d1(time,s1) VALUES (1,999)
CREATE DATABASE show_create_view_db
USE show_create_view_db
SHOW CREATE VIEW
SHOW CREATE TABLE
create database root.another
create database root.`重庆`.`1`.b
create timeSeries root.`重庆`.`1`.b.`2`.S1 int32
create timeSeries root.`重庆`.`1`.b.`2`.s2 string
create timeSeries root.`重庆`.`1`.b.S1 int32
create database tree_view_db
use tree_view_db
create view tree_table (tag1 tag, tag2 tag) as root.**
create view tree_table (tag1 tag, tag2 tag) as root."重庆"."1".**
drop view tree_table
create timeSeries root.`重庆`.`1`.b.`1`.s1 int32
use tree_view_db
create view tree_table (tag1 tag, tag2 tag) as root."重庆"."1".**
drop timeSeries root.`重庆`.`1`.b.`1`.s1
create device template t1 (S1 boolean, s9 int32)
set schema template t1 to root.`重庆`.`1`.b.`1`
create timeSeries root.`重庆`.`1`.b.`2`.f.g.h.S1 int32
select S1, s2 from root.`重庆`.`1`.b.`2`
use tree_view_db
create view tree_table (tag1 tag, tag2 tag) as root."重庆"."1".**
create view tree_table (tag1 tag, tag2 tag, S1 field) as root."重庆"."1".**
create timeSeries root.`重庆`.`1`.b.e.s1 int32
use tree_view_db
alter view view_not_exist add column col from col
create or replace view tree_table (tag1 tag, tag2 tag, S1 int32 field, s3 boolean from S1) as root."重庆"."1".**
create or replace view tree_table (tag1 tag, tag2 tag, S1 int32 field, s3 from s2, s8 field) as root."重庆"."1".**
create or replace view tree_table (tag1 tag, tag2 tag, S1 int32 field, s3 from s2) as root."重庆"."1".**
insert into tree_table(time, tag1, tag2, S1, s3) values (1, 1, 1, 1, 1)
alter view tree_table rename to view_table
select * from tree_table
alter view view_table rename column s1 to s11
alter view view_table set properties ttl=100
show tables details
desc view_table
show devices from view_table where tag1 = 'b'
show devices from view_table where tag1 = 'b' and tag2 is null
show devices from view_table where tag1 = 'b' and tag2 = '`2`'
count devices from view_table
create or replace view tree_view_db.view_table (tag1 tag, tag2 tag, s11 int32 field, s3 from s2) restrict with (ttl=100) as root.`重庆`.`1`.**
create user testUser 'testUser123456'
create or replace view tree_view_db.view_table (tag1 tag, tag2 tag, s11 int32 field, s3 from s2) restrict with (ttl=100) as root."重庆"."1".**
grant create on tree_view_db.view_table to user testUser
create or replace view tree_view_db.view_table (tag1 tag, tag2 tag, s11 int32 field, s3 from s2) restrict with (ttl=100) as root."重庆"."1".**
grant read_schema on root.`重庆`.** to user testUser
create or replace view tree_view_db.view_table (tag1 tag, tag2 tag, s11 int32 field, s3 from s2) restrict with (ttl=100) as root."重庆"."1".**
grant read_data on root.`重庆`.** to user testUser
alter database tree_view_db set properties ttl=100
create or replace view tree_view_db.view_table (tag1 tag, tag2 tag, s11 int32 field, s3 from s2) restrict as root."重庆"."1".**
show tables from tree_view_db
use tree_view_db
show devices from view_table where tag1 = 'b' and tag2 is null
show create view view_table
show create table view_table
create table a ()
show create view a
show create view information_schema.tables
show create table information_schema.tables
create or replace view a () as root.b.**
