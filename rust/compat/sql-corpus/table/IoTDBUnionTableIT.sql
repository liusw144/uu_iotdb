CREATE DATABASE test
USE test
create table table1(device STRING TAG, s1 INT32 FIELD, s2 INT32 FIELD)
insert into table1 values (1, 'd1', 1, 1)
insert into table1 values (2, 'd1', 2, 2)
create table table2(device STRING TAG, s1 INT64 FIELD, s2 DOUBLE FIELD)
insert into table2 values (1, 'd1', 1, 1.0)
insert into table2 values (3, 'd1', 3, 3.0)
create table table3(device STRING TAG, s1_testName INT64 FIELD, s2_testName DOUBLE FIELD)
insert into table3 values (1, 'd1', 1, 1.0)
insert into table3 values (3, 'd1', 3, 3.0)
create table table4(device STRING TAG, s1 TEXT FIELD, s2 DOUBLE FIELD)
select * from ((select * from table1) union all (select * from table2)) where s1>1 order by time
select col_a from ((select s1 as col_a, device as col_b from table1) union (select s2 as col_a, device as col_b from table2)) order by col_a
select col_a from ((select s1 as col_a, device as col_b from table1) union all (select s2 as col_a, device as col_b from table2)) order by col_a
