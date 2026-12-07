CREATE DATABASE root.sg1
create aligned timeseries root.sg1.d1(s1 INT32, s2 INT64, s3 FLOAT, s4 DOUBLE, s5 BOOLEAN, s6 TEXT)
insert into root.sg1.d1(time, s2, s4, s6) aligned values(1, 1, 1.0, 't1')
insert into root.sg1.d1(time, s1, s2, s3, s4, s5, s6) aligned values(2, 2, 2, 2.0, 2.0, true, 't2')
insert into root.sg1.d1(time, s1, s3, s5) aligned values(3, 3, 3.0, false)
insert into root.sg1.d1(time, s2, s4, s6) aligned values(4, 4, 4.0, 't4')
insert into root.sg1.d1(time, s1, s2, s3, s4, s5, s6) aligned values(5, 5, 5, 5.0, 5.0, false, 't5')
insert into root.sg1.d1(time, s2, s4, s6) aligned values(6, 6, 6.0, 't6')
insert into root.sg1.d1(time, s1, s2, s3, s4, s5, s6) aligned values(8, 8, 8, 8.0, 8.0, true, 't8')
insert into root.sg1.d1(time, s1, s3, s5) aligned values(9, 9, 9.0, true)
create timeseries root.sg1.d2.s1 INT32
create timeseries root.sg1.d2.s2 INT64
create timeseries root.sg1.d2.s3 FLOAT
create timeseries root.sg1.d2.s4 DOUBLE
create timeseries root.sg1.d2.s5 BOOLEAN
create timeseries root.sg1.d2.s6 TEXT
insert into root.sg1.d2(time, s1, s3, s5) values(1, 1, 1.0, true)
insert into root.sg1.d2(time, s1, s2, s3, s4, s5, s6) values(2, 2, 2, 2.0, 2.0, true, 't2')
insert into root.sg1.d2(time, s2, s4, s6) values(3, 3, 3.0, 't3')
insert into root.sg1.d2(time, s1, s3, s5) values(4, 4, 4.0, false)
insert into root.sg1.d2(time, s1, s2, s3, s4, s5, s6) values(5, 5, 5, 5.0, 5.0, false, 't5')
insert into root.sg1.d2(time, s1, s3, s5) values(6, 6, 6.0, false)
insert into root.sg1.d2(time, s1, s2, s3, s4, s5, s6) values(8, 8, 8, 8.0, 8.0, true, 't8')
insert into root.sg1.d2(time, s2, s4, s6) values(9, 9, 9.0, 't9')
select s1, s2, s3, s4, s5, s6 from root.sg1.d1 fill(previous)
select s1, s2, s3, s4, s5, s6 from root.sg1.d1 fill(previous) order by time desc
select s1, s2, s3, s4, s5, s6 from root.sg1.* fill(previous) align by device
select s1, s2, s3, s4, s5, s6 from root.sg1.* fill(previous) order by device,time desc align by device
select s1, s2, s3, s4, s5, s6 from root.sg1.d1 fill(linear)
select s1, s2, s3, s4, s5, s6 from root.sg1.* fill(linear) align by device
select s1, s2, s3, s4, s5, s6 from root.sg1.d1 fill(1000)
select s1, s2, s3, s4, s5, s6 from root.sg1.d1 fill(3.14)
select s1, s2, s3, s4, s5, s6 from root.sg1.d1 fill(true)
select s1, s2, s3, s4, s5, s6 from root.sg1.d1 fill('t0')
