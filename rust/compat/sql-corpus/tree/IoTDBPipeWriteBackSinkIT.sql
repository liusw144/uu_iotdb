create database root.source
create timeseries root.source.d1.s1 with datatype=INT32,encoding=PLAIN
insert into root.source.d1(time, s1) values (1, 1)
insert into root.source.d1(time, s1) values (2, 2)
flush
