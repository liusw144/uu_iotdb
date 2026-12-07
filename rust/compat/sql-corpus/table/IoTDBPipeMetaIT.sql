create table table1(a tag, b attribute, c int32) with (ttl=3000)
alter table table1 add column d int64
alter table table1 drop column c
alter table table1 set properties ttl=default
insert into table1 (a, b, d) values(1, 1, 1)
create table noTransferTable(a tag, b attribute, c int32) with (ttl=3000)
show tables from test
show devices from table1
insert into table1 (a, b, d) values(1, 2, 1)
show devices from table1
update table1 set b = '3'
show devices from table1
delete from table1
select * from table1
delete devices from table1 where a = '1'
show devices from table1
show tables from test
desc table1
drop table table1
show tables from test
drop database test
show databases
create database root.test
create timeSeries root.test.d1.s1 int32
insert into root.test.d1 (s1) values (1)
show databases
create table table1(a tag, b attribute, c int32) with (ttl=3000)
alter table table1 add column d int64
alter table table1 drop column b
alter table table1 set properties ttl=default
show databases
create user testUser 'password'
grant all on root.** to user testUser
grant create on db.tb to user testUser
grant drop on database test to user testUser
grant alter on any to user testUser with grant option
list privileges of user testUser
create database test
use test
create table table1(a tag, b attribute, c attribute, d int32)
insert into table1 (time, a, b, c, d) values(1, 1, null, 1, 1), (2, 2, 2, null, 2)
create database test
use test
create table table1(a tag, b attribute, c attribute, d int32)
insert into table1 (time, a, b, c, d) values(1, 1, 1, null, 1), (2, 2, null, 2, 2)
show devices from table1
