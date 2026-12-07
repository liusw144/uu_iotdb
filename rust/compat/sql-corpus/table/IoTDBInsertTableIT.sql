create database if not exists test
use test
CREATE TABLE sg10(tag1 string tag, s1 int64 field, s2 float field, s3 string field)
CREATE TABLE sg11(tag1 string tag, s1 int64 field, s2 float field, s3 string field)
use "test"
create table sg1 (tag1 string tag, s1 int32 field)
insert into sg1(tag1,time,s1) values('d1',1,2)
flush
insert into sg1(tag1,time,s1) values('d1',2,2)
insert into sg1(tag1,time,s1) values('d1',604800001,2)
flush
use "test"
create table sg2 (tag1 string tag, s1 int32 field)
insert into sg2(tag1,time,s1) values('d1',1,2)
flush
insert into sg2(tag1,time,s1) values('d1',2,2)
insert into sg2(tag1,time,s1) values('d1',604800001,2)
flush
show regions
show regions from test
use "test"
create table IF NOT EXISTS db2(tag1 string tag, s1 int32 field, s2 int32 field)
insert into db2(tag1, s1, s2, time) values ('d1', 2, 3, 1)
insert into db2(tag1, s1, time, s2) values ('d1', 20, 10, 30)
insert into db2(tag1, "time", s1, s2) values ('d1', 100, 200, 300)
select time, s1 from db2
use "test"
create table t3(tag1 string tag, s1 int32 field, s2 int32 field)
insert into t3(tag1, s1, s2, time, time) values ('d1', 2, 3, 1, 1)
USE "test"
create table sg4 (tag1 string tag, s0 int32 field)
INSERT INTO sg4(tag1, timestamp, s0) VALUES ('tag', 1, 1)
use "test"
SET CONFIGURATION enable_auto_create_schema='false'
create table sg6 (tag1 string tag, s1 int64 field, s2 int64 field)
SET CONFIGURATION enable_auto_create_schema='false'
SELECT * FROM sg6
SET CONFIGURATION enable_auto_create_schema='true'
use "test"
CREATE TABLE sg7 (tag1 string tag, s1 boolean field, s2 float field, s3 int32 field)
insert into sg7(tag1,time,s1,s2,s3) values('d2',1,null,1.0,1)
insert into sg7(tag1,time,s1,s2,s3) values('d2',2,true,null,2)
insert into sg7(tag1,time,s1,s2,s3) values('d2',3,true,3.0,null)
select * from sg7
use "test"
CREATE TABLE insert_null (region string tag, time_test timestamp time, s1 int64 field)
insert into insert_null values('SZ', null, 1)
insert into insert_null(region, time_test, s1) values('SZ', null, 1)
insert into insert_null(region, time_test, s1) values('SZ', 2, 2),('HK', null ,3)
USE test
CREATE TABLE rejected_time_expression (device_id STRING TAG, value INT64 FIELD)
CREATE TABLE rejected_custom_time_expression (device_id STRING TAG, event_time TIMESTAMP TIME, value INT64 FIELD)
INSERT INTO rejected_time_expression (device_id, value, time) VALUES ('d1', 1, ?)
INSERT INTO rejected_custom_time_expression (device_id, event_time, value) VALUES ('d1', ?, 1)
INSERT INTO rejected_custom_time_expression VALUES ('d1', ?, 1)
INSERT INTO rejected_time_expression (time, device_id, value) VALUES (1735660800000, 'd1', ?)
INSERT INTO rejected_time_expression (time, device_id, value) VALUES (1735660800000, 'valid', 1), (?, 'invalid', 2)
INSERT INTO rejected_time_expression VALUES (1735660800000, 'valid', 1), (?, 'invalid', 2)
INSERT INTO rejected_time_expression (time, device_id, value) VALUES (NULL, 'd1', 1)
INSERT INTO rejected_time_expression VALUES (NULL, 'd1', 1)
USE test
CREATE TABLE supported_time_expression (device_id STRING TAG, value INT64 FIELD)
use "test"
CREATE TABLE sg8 (tag1 string tag, s1 float field, s2 double field)
insert into sg8(tag1,time,s1,s2) values('d2',1,NaN,NaN)
insert into sg8(tag1,time,s1,s2) values('d2',1,"NaN","NaN")
insert into sg8(tag1,time,s1,s2) values('d2',1,'NaN','NaN')
select * from sg8
USE "test"
CREATE TABLE sg9(tag1 string tag, s1 int64 field, s2 float field, s3 string field)
insert into sg9(tag1, s1, s2, s3) values ('d1',1, 1, '1')
insert into sg9(tag1, s2, s1, s3) values ('d1',2, 2, '2')
insert into sg9(tag1, s3, s2, s1) values ('d1','3', 3, 3)
insert into sg9(tag1, s1) values ('d1',1)
insert into sg9(tag1, s2) values ('d1',2)
insert into sg9(tag1, s3) values ('d1','3')
select count(s1), count(s2), count(s3) from sg9
insert into sg10(s3) values ('d1', '1'), ('d1', '2')
insert into sg10(tag1, s1, s2) values ('d1', 1, 1), ('d1', 2, 2)
insert into sg11(tag1, time, time) values ('d1', 1, 1)
insert into sg11(tag1, time, s1, time) values ('d1', 1, 1, 1)
use "test"
create table wf12 (tag1 string tag, status boolean field, temperature float field)
insert into wf12(tag1, time, status) values ('wt01', 1, true)
insert into wf12(tag1, time, status) values ('wt01', 2, true), ('wt01', 3, false)
insert into wf12(tag1, time, status) values ('wt01', 4, true), ('wt01', 5, true), ('wt01', 6, false)
insert into wf12(tag1, time, temperature, status) values ('wt01', 7, 15.3, true)
insert into wf12(tag1, time, temperature, status) values ('wt01', 8, 18.3, false), ('wt01', 9, 23.1, false)
insert into wf12(tag1, time, temperature, status) values ('wt01', 10, 22.3, true), ('wt01', 11, 18.8, false), ('wt01', 12, 24.4, true)
select count(status) from wf12
select count(temperature) from wf12
use "test"
create table wf13 (tag1 string tag, status boolean field, temperature float field)
insert into wf13(tag1, time, status) values('wt01', 1, 1.0), ('wt01', 2, 'hello')
SET CONFIGURATION enable_auto_create_schema='false'
use "test"
create table wf14 (tag1 string tag, status boolean field, temperature float field)
insert into wt14(time, s1, s2) values(100, null, 1), (101, null, 2)
use "test"
CREATE TABLE wf15 (wt string tag, s1 double field, s2 double field)
INSERT INTO wf15(wt, time, s1) VALUES ('1', 6, 10),('1', 7,12),('1', 8,14),('1', 9,160),('1', 10,null),('1', 11,58)
SET CONFIGURATION enable_auto_create_schema='true'
use "test"
CREATE TABLE wf16 (tag1 string tag, status boolean field)
insert into wf16(tag1, time, status) values('wt01', 1618283005586000, true), ('wt01', 1618283005586001, false)
use "test"
insert into wf16(tag1, time, status) values('wt01', -1618283005586000, true), ('wt01', -1618283005586001, false)
use "test"
create table sg17 (tag1 string tag, s1 int32 field)
insert into sg17(tag1, time, s1) values('d1', 604800010,1)
flush
insert into sg17(tag1, time, s1) values('d1', 604799990,1), ('d1', 604800001,1)
flush
select time, s1 from sg17
use "test"
create table if not exists sg18 (tag1 string tag, s1 string attribute, s2 int32 field)
insert into sg18(tag1, s1, s2) values('d1','1', 1)
insert into sg18(tag1, s1, s2) values('d2', 2, 2)
select time, s1, s2 from sg18 order by s1
use "test"
create table if not exists sg19 (tag1 string tag, ss1 string attribute, ss2 int32 field)
insert into sg19(time, tag1, ss1, ss2) values(1, 'd1','1', 1)
insert into sg19(time, tag1, ss1, ss2) values(2, 'd2', 2, 2)
insert into sg19(TIME, TAG1, SS1, SS2) values(3, 'd3','3', 3)
insert into sg19(TIME, TAG1, SS1, SS2) values(4, 'd4', 4, 4)
insert into sg19(TIme, Tag1, Ss1, Ss2) values(5, 'd5','5', 5)
insert into sg19(TIme, Tag1, sS1, sS2) values(6, 'd6', 6, 6)
select time, ss1, ss2 from sg19 order by time
USE "test"
select * from table19_2 order by time
USE "test"
CREATE TABLE tAbLE19_3 (tag1 string tag, attr1 string attribute, m1 double field)
select * from table19_3 order by time
USE "test"
select * from table19_4 order by time
USE "test"
CREATE TABLE tAbLE19_5 (tag1 string tag, attr1 string attribute, m1 double field)
select * from table19_5 order by time
SET CONFIGURATION enable_auto_create_schema='true'
USE "test"
create table table20 (device_id string tag,attribute STRING ATTRIBUTE,boolean boolean FIELD,int32 int32 FIELD,int64 int64 FIELD,float float FIELD,double double FIELD,text text FIELD,string string FIELD,blob blob FIELD,timestamp01 timestamp FIELD,date date FIELD)
select time, device_id, attribute, boolean, int32, int64, float, double, text, string, blob, timestamp, date from table20 order by time
use "test"
create table if not exists sg21 (tag1 string tag, ss1 string attribute, ss2 int32 field)
insert into sg21(tag1) values('1')
insert into sg21(time) values(1)
insert into sg21(ss1) values('1')
insert into sg21(ss2) values(1)
show devices from sg21
select time, ss1, ss2 from sg21 order by time
use "test"
create table attr_null_insert(tag1 string tag, attr1 string attribute, attr2 string attribute, s1 int32 field)
insert into attr_null_insert(time, tag1, attr1, attr2, s1) values(1, 'd1', 'old1', 'old2', 1)
insert into attr_null_insert(time, tag1, attr1, attr2, s1) values(2, 'd1', null, null, 2)
insert into attr_null_insert(time, tag1, attr1, attr2, s1) values(3, 'd1', null, 'new2', 3)
update attr_null_insert set attr1 = null where tag1 = 'd1'
show devices from attr_null_insert
use "test"
create table sg22 (tag1 string tag, s1 int64 field)
alter table sg22 set properties TTL=1
use "test"
create table sg23 (tag1 string tag, s1 int64 field)
select time, s1 from sg23
SET CONFIGURATION enable_auto_create_schema='true'
USE "test"
CREATE TABLE table4 (tag1 string tag, attr1 string attribute, m1 double field)
FLush
FLush
select * from table4
use "test"
create table table5(d1 string tag, s1 int32 field, s2 int32 field)
insert into table5(time, d1,s1,s2) values(1,'a',1,null)
insert into table5(time, d1,s1,s2) values(2,'a',null,null)
select * from table5
flush
select * from table5
create database "test"
use "test"
create table insert_with_changed_schema(d1 string tag, s1 int32 field, s2 int32 field)
insert into insert_with_changed_schema(time, d1,s1,s2) values(1,'a',1, 1)
drop table insert_with_changed_schema
create table insert_with_changed_schema(d3 string tag, d2 string tag, s1 int32 field, s2 int32 field)
insert into insert_with_changed_schema(time, d3, d2, s1, s2) values(1,'a', 'b', 1, 1)
flush
use "test"
create table sg24 (tag1 string tag, s1 int64 field)
