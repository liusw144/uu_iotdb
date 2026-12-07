CREATE DATABASE root.sg.a
CREATE DATABASE root.sg.b
CREATE DATABASE root.sg2.c
CREATE DATABASE root.case2
create timeseries root.sg.a.d1.t with datatype=FLOAT tags(k1=k1v1, k2=k2v1, k3=k3v1)
create timeseries root.sg.b.d2.t with datatype=FLOAT tags(k1=k1v1, k2=k2v2)
create timeseries root.sg.a.d3.t with datatype=FLOAT tags(k1=k1v2, k2=k2v1)
create timeseries root.sg.b.d4.t with datatype=FLOAT tags(k1=k1v2, k2=k2v2)
create timeseries root.sg.a.d5.t with datatype=FLOAT tags(k1=k1v1)
create timeseries root.sg.b.d6.t with datatype=FLOAT tags(k2=k2v1)
create timeseries root.sg.a.d7.t with datatype=FLOAT
create timeseries root.sg2.c.d8.t with datatype=TEXT tags(k3=k3v1)
insert into root.sg.a.d1(time, t) values(1, 1.1)
insert into root.sg.b.d2(time, t) values(1, 1.2)
insert into root.sg.a.d3(time, t) values(1, 1.3)
insert into root.sg.b.d4(time, t) values(1, 1.4)
insert into root.sg.a.d5(time, t) values(1, 1.5)
insert into root.sg.b.d6(time, t) values(1, 1.6)
insert into root.sg.a.d7(time, t) values(1, 1.7)
insert into root.sg2.c.d8(time, t) values(1, 'abc')
insert into root.sg.a.d1(time, t) values(10, 2.1)
insert into root.sg.b.d2(time, t) values(10, 3.2)
insert into root.sg.a.d3(time, t) values(10, 4.3)
insert into root.sg.b.d4(time, t) values(10, 5.4)
insert into root.sg.a.d5(time, t) values(10, 6.5)
insert into root.sg.b.d6(time, t) values(10, 7.6)
insert into root.sg.a.d7(time, t) values(10, 8.7)
create timeseries root.case2.d1.s1 with datatype=FLOAT tags(k1=v1)
create timeseries root.case2.d2.s1 with datatype=FLOAT tags(k1=v1)
create timeseries root.case2.d1.s2 with datatype=FLOAT tags(k1=v2)
create timeseries root.case2.d3.s1 with datatype=FLOAT tags(k1=v2)
insert into root.case2.d1(time, s1) values(10, 8.8)
insert into root.case2.d2(time, s1) values(10, 7.7)
insert into root.case2.d1(time, s2) values(10, 6.6)
insert into root.case2.d3(time, s1) values(10, 9.9)
create timeseries root.test.g_0.tab1.s_0 with datatype=int32
create timeseries root.test.g_0.tab1.s_1 with datatype=int32
insert into root.test.g_0.tab1(time,s_0,s_1) values (1,1,1)
alter timeseries root.test.g_0.tab1.s_0 add tags city=beijing
SELECT COUNT(t), AVG(t), MAX_TIME(t), MIN_TIME(t), MAX_VALUE(t), MIN_VALUE(t), EXTREME(t) FROM root.sg.** GROUP BY TAGS(k1)
SELECT COUNT(t + 1), AVG(t + 1) FROM root.sg.** GROUP BY TAGS(k1)
SELECT COUNT(t), AVG(t), MAX_TIME(t), MIN_TIME(t), MAX_VALUE(t), MIN_VALUE(t), EXTREME(t) FROM root.sg.** GROUP BY TAGS(k1) HAVING avg(t) > 3
SELECT COUNT(t) FROM root.sg.** GROUP BY TAGS(k1, k2)
SELECT COUNT(t) FROM root.sg.** WHERE time > 1 GROUP BY TAGS(k1)
SELECT AVG(t) FROM root.** GROUP BY TAGS(k3)
SELECT AVG(t) FROM root.sg.** WHERE t > 1.5 GROUP BY TAGS(k1)
SELECT avg(s1), avg(s2) FROM root.case2.** GROUP BY TAGS(k1)
select count(s_0) ,count(s_1) from root.test.g_0.tab1 group by tags(city)
SELECT s1 FROM root.case2.** GROUP BY TAGS(k1)
