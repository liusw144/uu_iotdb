insert into root.sg1.d1(time, s1) aligned values (1,1), (2,2)
flush
delete from root.sg1.d1.s1 where time > 1
select count(s1) from root.sg1.d1
select count(s1) from root.sg1.d1
