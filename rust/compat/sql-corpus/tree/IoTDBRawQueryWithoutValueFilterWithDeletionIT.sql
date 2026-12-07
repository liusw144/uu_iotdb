delete timeseries root.sg1.d1.s2
delete from root.sg1.d1.s2 where time <= 40
delete from root.sg1.d1.s1 where time <= 21
delete from root.sg1.d1.s5 where time <= 31 and time > 20
select * from root.sg1.d1
select * from root.sg1.*
select * from root.sg1.d1 where time >= 9 and time <= 33
select s1,s4,s5 from root.sg1.d1
select s1,s4 from root.sg1.d1
select s1,s4,s5 from root.sg1.d1 where time >= 16 and time <= 34
select d2.s5, d1.s4, d2.s1, d1.s5, d2.s4, d1.s1 from root.sg1 where time >= 16 and time <= 34
