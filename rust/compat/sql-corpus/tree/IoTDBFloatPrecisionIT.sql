CREATE DATABASE root.vehicle.f0
CREATE DATABASE root.vehicle.d0
select * from root.vehicle.**
flush
select * from root.vehicle.**
create timeseries root.sg.d1.s1 with datatype=float, encoding=rle
create timeseries root.sg.d1.s2 with datatype=double, encoding=rle
insert into root.sg.d1(time, s1, s2) values (1, 6.5536403E8, 9.223372036854E18)
insert into root.sg.d1(time, s1, s2) values (2, 3.123456768E20, 9.223372036854E100)
insert into root.sg.d1(time, s1, s2) values (3, NaN, NaN)
select s1, s2 from root.sg.d1
flush
select s1, s2 from root.sg.d1
