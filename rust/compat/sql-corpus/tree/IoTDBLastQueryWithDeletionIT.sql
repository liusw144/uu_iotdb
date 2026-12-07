delete timeseries root.sg1.d1.s2
delete from root.sg1.d1.s1 where time <= 27
select last * from root.sg1.d1 order by timeseries asc
select last * from root.sg1.* order by timeseries asc
select last * from root.sg1.d1 where time > 30 order by timeseries asc
select last s1, s4, s5 from root.sg1.d1 order by timeseries asc
select last s1, s4 from root.sg1.d1 order by timeseries asc
select last s1, s4, s5 from root.sg1.d1 where time > 30 order by timeseries asc
select last d2.s5, d1.s4, d2.s1, d1.s5, d2.s4, d1.s1 from root.sg1 where time > 30 order by timeseries asc
