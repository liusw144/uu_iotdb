create timeSeries root.ln.wf01.wt01.status0 with datatype=BOOLEAN,encoding=PLAIN
create timeSeries root.ln.wf01.wt01.status1 with datatype=BOOLEAN,encoding=PLAIN
count timeSeries root.ln.**
CREATE ALIGNED TIMESERIES root.ln.wf01.GPS(latitude FLOAT encoding=PLAIN compressor=SNAPPY, longitude FLOAT encoding=PLAIN compressor=SNAPPY)
create timeSeries root.ln.wf01.wt01.status1(status) with datatype=BOOLEAN,encoding=PLAIN
count timeSeries root.ln.**
create timeSeries root.ln.wf01.wt01.status0(status0) with datatype=BOOLEAN,encoding=PLAIN
create timeSeries root.ln.wf01.wt01.status1(status1) with datatype=BOOLEAN,encoding=PLAIN
count timeSeries root.ln.**
insert into root.ln.wf01.wt01(time, status0) values(now(), false)
create timeSeries root.ln.wf01.wt01.status1 with datatype=BOOLEAN,encoding=PLAIN
count timeSeries root.ln.**
create timeSeries root.ln.wf01.wt01.status0 with datatype=BOOLEAN,encoding=PLAIN
ALTER timeSeries root.ln.wf01.wt01.status0 ADD TAGS tag3=v3
create timeSeries root.ln.wf01.wt01.status1 with datatype=BOOLEAN,encoding=PLAIN
count timeSeries root.ln.**
create timeSeries root.ln.wf01.wt01.status0 with datatype=BOOLEAN,encoding=PLAIN
ALTER timeSeries root.ln.wf01.wt01.status0 ADD ATTRIBUTES attr1=newV1
create timeSeries root.ln.wf01.wt01.status1 with datatype=BOOLEAN,encoding=PLAIN
count timeSeries root.ln.**
create timeSeries root.ln.wf01.wt01.status0 with datatype=BOOLEAN,encoding=PLAIN
ALTER timeSeries root.ln.wf01.wt01.status0 ADD ATTRIBUTES attr1=newV1
ALTER timeSeries root.ln.wf01.wt01.status0 RENAME attr1 TO newAttr1
create timeSeries root.ln.wf01.wt01.status1 with datatype=BOOLEAN,encoding=PLAIN
count timeSeries root.ln.**
create timeSeries root.ln.wf01.wt01.status0(status0) with datatype=BOOLEAN,encoding=PLAIN
delete timeSeries root.ln.wf01.wt01.status0
create database root.sg
count databases
create schema template t1 (s1 INT64 encoding=RLE, s2 INT64 encoding=RLE, s3 INT64 encoding=RLE compression=SNAPPY)
create database root.sg1
count databases
create schema template t1 (s1 INT64 encoding=RLE, s2 INT64 encoding=RLE, s3 INT64 encoding=RLE compression=SNAPPY)
alter schema template t1 add (rest FLOAT encoding=RLE, FLOAT2 TEXT encoding=PLAIN compression=SNAPPY)
create database root.sg1
count databases
create schema template t1 (s1 INT64 encoding=RLE, s2 INT64 encoding=RLE, s3 INT64 encoding=RLE compression=SNAPPY)
drop schema template t1
create database root.sg1
count databases
create schema template t1 (s1 INT64 encoding=RLE, s2 INT64 encoding=RLE, s3 INT64 encoding=RLE compression=SNAPPY)
create database root.sg1
set schema template t1 to root.sg1
create database root.sg2
count databases
create schema template t1 (s1 INT64 encoding=RLE, s2 INT64 encoding=RLE, s3 INT64 encoding=RLE compression=SNAPPY)
create database root.sg1
set schema template t1 to root.sg1
unset schema template t1 from root.sg1
create database root.sg2
count databases
create schema template t1 (s1 INT64 encoding=RLE, s2 INT64 encoding=RLE, s3 INT64 encoding=RLE compression=SNAPPY)
create database root.sg1
set schema template t1 to root.sg1
create timeSeries using device template on root.sg1.d1
create timeSeries using device template on root.sg1.d2
count timeSeries root.sg1.**
create schema template t1 (s1 INT64 encoding=RLE, s2 INT64 encoding=RLE, s3 INT64 encoding=RLE compression=SNAPPY)
create database root.sg1
set schema template t1 to root.sg1
create timeSeries using device template on root.sg1.d1
create timeSeries using device template on root.sg1.d2
delete timeSeries of schema template t1 from root.sg1.*
create database root.sg2
count databases
create database root.sg1
create database root.sg2
count databases
create database root.sg1
ALTER DATABASE root.sg1 WITH MAX_SCHEMA_REGION_GROUP_NUM=2, MAX_DATA_REGION_GROUP_NUM=3
create database root.sg2
count databases
create database root.sg1
drop database root.sg1
create database root.sg2
count databases
create user `ln_write_user` 'write_pwd123456'
create database root.sg1
count databases
create role `test`
create database root.sg1
count databases
create user `ln_write_user` 'write_pwd123456'
create role `test`
grant role test to ln_write_user
create database root.sg1
count databases
create user `ln_write_user` 'write_pwd123456'
GRANT READ_DATA, WRITE_DATA ON root.t1.** TO USER ln_write_user
REVOKE READ_DATA, WRITE_DATA ON root.t1.** FROM USER ln_write_user
create database root.sg1
count databases
create role `test`
GRANT READ ON root.** TO ROLE test
REVOKE READ ON root.** FROM ROLE test
create database root.sg1
count databases
create user `ln_write_user` 'write_pwd123456'
create role `test`
grant role test to ln_write_user
revoke role test from ln_write_user
create database root.sg1
count databases
create user `ln_write_user` 'write_pwd123456'
drop user `ln_write_user`
create database root.sg1
count databases
create role `test`
drop role test
create database root.sg1
count databases
