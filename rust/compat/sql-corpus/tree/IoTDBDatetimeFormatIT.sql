SELECT s1 FROM root.sg1.d1
DELETE DATABASE root.sg1
CREATE DATABASE root.sg
CREATE TIMESERIES root.sg.d1.s2 WITH DATATYPE=DOUBLE, ENCODING=PLAIN
insert into root.sg.d1(time,s2) values (1618283005586000, 8.76)
select * from root.sg.d1
select * from root.sg.d1 where time=53251-05-07T17:06:26.000+08:00
insert into root.sg.d1(time,s2) values (16182830055860000000, 8.76)
DELETE DATABASE root.sg
