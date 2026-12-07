create timeseries root.sg.d1.s0 with datatype=float
create timeseries root.sg.d1.s1 with datatype=float
create aligned timeseries root.sg.d1(s0 float, s1 float)
insert into root.sg.d1(time, s0, s1) aligned values (3, null, 25.34)
insert into root.sg.d1(time, s0, s1) values (3, null, 25.34)
insert into root.sg.d1(time, s0, s1) aligned values (4, null, null)
insert into root.sg.d1(time, s0, s1) values (4, null, null)
flush
select count(*) from root.sg.**
