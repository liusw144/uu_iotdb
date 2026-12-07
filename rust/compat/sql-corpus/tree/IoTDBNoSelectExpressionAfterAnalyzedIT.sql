insert into root.sg.d1(time,s1) values(1,1)
insert into root.sg.d2(time,s1,s2) values(1,1,1)
select s2 from root.sg.d1 where s1>0 align by device
select count(s2) from root.sg.d1 where s1>0 align by device
select count(s1), count(s2) from root.sg.* where s1>0 align by device
select s1, s2 from root.sg.* where s1>0 align by device
select s2 from root.sg.d1 where s1>0
select count(s2) from root.sg.d1 where s1>0
