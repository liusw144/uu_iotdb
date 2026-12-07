CREATE DATABASE root.test
create timeseries root.test.table1.d1.s1 string
insert into root.test.table1.d1(time,s1) values(0, null), (1, 1)
flush
insert into root.test.table1.d1(time,s1) values(0, 0)
flush
create aligned timeseries root.test.table2.d1(s1 string)
insert into root.test.table2.d1(time,s1) aligned values(0, 0)
insert into root.test.table2.d1(time,s1) aligned values(1, 1)
CREATE DATABASE test
USE test
create view table1(id1 tag, s1 string) as root.test.table1.**
create view table2(id1 tag, s1 float) as root.test.table2.**
select * from table1
select * from table2
