create database root.test.sg
create database root.test.ABCDEFGHIJKLMNOPQRSTUVWXYZ_abcdefghijklmnopqrstuvwxyz1
create database root.sg
create timeseries root.sg.non_aligned.s1 with datatype=INT32
create timeseries root.sg.non_aligned.s2 with datatype=DOUBLE
create aligned timeseries root.sg.aligned(s1 INT32, s2 DOUBLE)
create timeseries root.sg.deleted_measurement.s1 with datatype=INT32
create timeseries root.sg.deleted_measurement.s2 with datatype=DOUBLE
insert into root.sg.non_aligned(time, s1, s2) values(1, 1, 1.0), (2, 2, 2.0), (3, 3, 3.0)
insert into root.sg.aligned(time, s1, s2) values(1, 10, 10.0), (2, 20, 20.0), (3, 30, 30.0)
insert into root.sg.deleted_measurement(time, s1, s2) values(1, 100, 100.0), (2, 200, 200.0)
flush
delete from root.sg.non_aligned.s1 where time > 2
delete from root.sg.aligned.* where time > 2
delete timeseries root.sg.deleted_measurement.s1
flush
select * from root.sg.non_aligned
select * from root.sg.aligned
select * from root.sg.deleted_measurement
count timeseries root.sg.deleted_measurement.*
show devices root.sg.aligned
create database root.sg
create aligned timeseries root.sg.aligned(s0 INT32, s1 INT64, s2 DOUBLE)
insert into root.sg.aligned(time, s0, s1, s2) aligned values(1, 1, 10, 1.0), (2, 2, 20, 2.0), (3, 3, 30, 3.0)
delete timeseries root.sg.aligned.s1
select s0,s2 from root.sg.aligned
count timeseries root.sg.aligned.*
show devices root.sg.aligned
