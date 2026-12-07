create timeseries root.sg.d1.s1 WITH DATATYPE=INT64, encoding=RLE
create timeseries root.sg.d1.s2 WITH DATATYPE=INT32, encoding=Gorilla
create timeseries root.sg.d2.s1 WITH DATATYPE=INT64, encoding=RLE
create timeseries root.sg.d2.s2 WITH DATATYPE=INT32, encoding=Gorilla
insert into root.sg.d1(time, s1, s2) values(1, 1, 2)
insert into root.sg.d1(time, s1, s2) values(2, 2, 3)
insert into root.sg.d1(time, s1, s2) values(3, 3, 4)
insert into root.sg.d1(time, s1, s2) values(5, 5, 6)
insert into root.sg.d1(time, s1, s2) values(6, 6, 7)
insert into root.sg.d1(time, s1, s2) values(7, 7, 8)
insert into root.sg.d1(time, s1, s2) values(8, null, 9)
insert into root.sg.d1(time, s1, s2) values(9, 9, 10)
insert into root.sg.d1(time, s1, s2) values(10, 10, 11)
flush
insert into root.sg.d2(time, s1, s2) values(now(), null, 9)
insert into root.sg.d2(time, s1, s2) values(now(), 9, 10)
insert into root.sg.d2(time, s1, s2) values(now(), 10, 11)
set ttl to root.sg.d1 3600000
set ttl to root.sg.d2 3600000
unset ttl to root.sg.d1
unset ttl to root.sg.d2
show devices root.sg.** where time > 0
