select s1 from root.sg1.d1 where (time > 4 and s1 <= 6) or (s2 > 3 and time <= 5)
select s1 from root.sg1.d1 where (time > 4 and s1 <= 6) and (s2 > 3 and time <= 5)
select s1 from root.sg1.d1 where s3 == '1'
select s1 from root.sg1.d1 where s4 == '2024-01-01'
select s1 from root.sg1.d1 where s5 == 1
select s1 from root.sg1.d1 where s3 != '1'
select s1 from root.sg1.d1 where s4 != '2024-01-01'
select s1 from root.sg1.d1 where s5 != 1
select s1 from root.sg1.d1 where s3 > '0'
select s1 from root.sg1.d1 where s4 > '2024-01-01'
select s1 from root.sg1.d1 where s5 > 0
select s1 from root.sg1.d1 where s3 < '1'
select s1 from root.sg1.d1 where s4 < '2024-01-02'
select s1 from root.sg1.d1 where s5 < 1
select s1 from root.sg1.d1 where s3 >= '1'
select s1 from root.sg1.d1 where s4 >= '2024-01-01'
select s1 from root.sg1.d1 where s5 >= 1
select s1 from root.sg1.d1 where s3 <= '1'
select s1 from root.sg1.d1 where s4 <= '2024-01-01'
select s1 from root.sg1.d1 where s5 <= 1
select s1 from root.sg1.d1 where s3 == '1'
select s1 from root.sg1.d1 where s3 == '1'
select s1 from root.sg1.d1 where s4 == '2024-01-01'
select s1 from root.sg1.d1 where s5 == 1
create database root.sg1
create timeseries root.sg1.d1.s1 with datatype=INT32,encoding=PLAIN
create timeseries root.sg1.d1.s2 with datatype=DOUBLE,encoding=PLAIN
create timeseries root.sg1.d1.s3 with datatype=STRING,encoding=PLAIN
create timeseries root.sg1.d1.s4 with datatype=DATE,encoding=PLAIN
create timeseries root.sg1.d1.s5 with datatype=TIMESTAMP,encoding=PLAIN
insert into root.sg1.d1(time,s1,s2,s3,s4,s5) values(0,0,0,'0','2024-01-01',0)
insert into root.sg1.d1(time,s1,s2,s3,s4,s5) values(1,1,1,'1','2024-01-02',1)
insert into root.sg1.d1(time,s1,s2) values(2,2,2)
insert into root.sg1.d1(time,s1,s2) values(3,3,3)
insert into root.sg1.d1(time,s1,s2) values(4,4,4)
insert into root.sg1.d1(time,s1,s2) values(5,5,5)
insert into root.sg1.d1(time,s1,s2) values(6,6,6)
insert into root.sg1.d1(time,s1,s2) values(7,7,7)
insert into root.sg1.d1(time,s1,s2) values(8,8,8)
insert into root.sg1.d1(time,s1,s2) values(9,9,9)
