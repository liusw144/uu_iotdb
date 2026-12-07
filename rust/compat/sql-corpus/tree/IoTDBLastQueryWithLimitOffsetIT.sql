insert into root.sg.d1(time, s1, s2) values(1, 1, 1)
insert into root.sg.d2(time, s1, s2) aligned values(2, 1, 1)
select last * from root.sg.* order by timeseries asc limit 1
select last * from root.sg.* order by timeseries asc offset 3
select last * from root.sg.* order by timeseries asc limit 2 offset 1
select last * from root.sg.* order by timeseries asc slimit 1
select last * from root.sg.* order by timeseries asc soffset 1
select last * from root.sg.* order by timeseries asc slimit 1 soffset 1
select last * from root.sg.** order by time desc, timeseries desc limit 1
