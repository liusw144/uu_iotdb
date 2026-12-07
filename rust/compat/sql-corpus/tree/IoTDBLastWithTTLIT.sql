insert into root.sg.d1(time, s1, s2) values(1, 1, 1)
insert into root.sg.d2(time, s1, s2) aligned values(2, 1, 1)
select last * from root.sg.* order by timeseries asc
set ttl to root.sg 1
select last * from root.sg.* order by timeseries asc
