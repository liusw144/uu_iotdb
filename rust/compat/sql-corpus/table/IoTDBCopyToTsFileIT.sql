CREATE DATABASE test_db
USE test_db
create table table1(tag1 string tag, tag2 string tag, s1 int32 field, s2 int32 field)
insert into table1(time, tag1, tag2, s1, s2) values (1, 't1_1', 't2', 1, 1)
insert into table1(time, tag1, tag2, s1, s2) values (2, 't1_1', 't2', 2, 2)
insert into table1(time, tag1, tag2, s1, s2) values (3, 't1_1', 't2', 3, 3)
insert into table1(time, tag1, tag2, s1, s2) values (1, 't1_2', 't2', 1, 1)
insert into table1(time, tag1, tag2, s1, s2) values (2, 't1_2', 't2', 2, 2)
insert into table1(time, tag1, tag2, s1, s2) values (3, 't1_2', 't2', 3, 3)
create table table2(tag1 string tag, tag2 string tag, s1 int32 field, s2 int32 field)
insert into table2(time, tag1, tag2, s1, s2) values (1, 't1_1', 't2', 1, 1)
