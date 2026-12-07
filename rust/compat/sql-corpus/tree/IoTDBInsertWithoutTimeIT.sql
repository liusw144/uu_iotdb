CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d1.s1 INT64
CREATE TIMESERIES root.sg1.d1.s2 FLOAT
CREATE TIMESERIES root.sg1.d1.s3 TEXT
insert into root.sg1.d1(s1, s2, s3) values (1, 1, '1')
insert into root.sg1.d1(s2, s1, s3) values (2, 2, '2')
insert into root.sg1.d1(s3, s2, s1) values ('3', 3, 3)
insert into root.sg1.d1(s1) values (1)
insert into root.sg1.d1(s2) values (2)
insert into root.sg1.d1(s3) values ('3')
select count(s1), count(s2), count(s3) from root.sg1.d1
DELETE FROM root.sg1.d1.s1, root.sg1.d1.s2, root.sg1.d1.s3
insert into root.sg1.d1(time) values (1)
insert into root.sg1.d1(s3) values ('1'), ('2')
insert into root.sg1.d1(s1, s2) values (1, 1), (2, 2)
insert into root.sg1.d1(time, time) values (1, 1)
insert into root.sg1.d1(time, s1, time) values (1, 1, 1)
