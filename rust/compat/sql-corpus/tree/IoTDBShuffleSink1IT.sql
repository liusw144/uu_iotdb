create database root.single
insert into root.single.d1(time,s1) values (1,2)
insert into root.single.d1(time,s1) values (now(),3)
insert into root.single.d2(time,s1) values (1,4)
insert into root.single.d2(time,s1) values (now(),5)
create database root.sg
insert into root.sg.d1(time,s1,s2) values (1,2,2)
insert into root.sg.d1(time,s1,s2) values (now(),3,3)
insert into root.sg.d2(time,s1,s2) values (1,4,4)
insert into root.sg.d2(time,s1,s2) values (now(),5,5)
select count(s1) from root.single.** align by device
select count(s1),count(s2) from root.sg.** align by device
select count(s1),count(s2) from root.single.** where s1 <= 4 align by device
select count(s1),count(s2) from root.sg.** where s1 <= 4 align by device
select count(s1),count(s2) from root.single.** order by time align by device
select count(s1),count(s2) from root.sg.** order by time align by device
select count(s1),count(s2) from root.single.** where s1 <= 4 order by time align by device
select count(s1),count(s2) from root.sg.** where s1 <= 4 order by time align by device
