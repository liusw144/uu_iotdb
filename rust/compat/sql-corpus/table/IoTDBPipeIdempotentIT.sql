create table test()
create view test(s1 int32 field) restrict as root.a.**
create table test()
alter table test add column a tag
create view test(s1 int32 field) restrict as root.a.**
alter view test add column a tag
create table test()
alter table test set properties ttl=100
create view test(s1 int32 field) restrict as root.a.**
alter view test set properties ttl=100
create table test(a tag, b attribute, c int32)
alter table test drop column b
create view test(a tag, s1 int32 field) restrict as root.a.**
alter view test drop column s1
create table test()
drop table test
create view test(s1 int32 field) restrict as root.a.**
drop view test
create view test(a tag, s1 int32 field) restrict as root.a.**
alter view test rename column a to b
create view test(s1 int32 field) restrict as root.a.**
alter view test rename to test1
create user newUser 'password123456'
create user newUser 'password123456'
drop user newUser
create role newRole
create role newRole
drop role newRole
create user newUser 'password123456'
alter user newUser set password 'passwd123456789'
create user newUser 'password123456'
create role newRole
grant role newRole to newUser
create user newUser 'password123456'
create role newRole
grant role newRole to newUser
revoke role newRole from newUser
create user newUser 'password123456'
grant all to user newUser with grant option
create user newUser 'password123456'
grant all to user newUser with grant option
revoke all from user newUser
create table test(a tag)
create table test(a tag)
CREATE TABLE t1 (time TIMESTAMP TIME,dId STRING TAG,s1 INT32 FIELD)
ALTER TABLE t1 ALTER COLUMN s1 SET DATA TYPE INT64
show databases
