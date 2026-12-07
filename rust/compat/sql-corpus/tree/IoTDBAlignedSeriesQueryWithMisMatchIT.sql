insert into root.sg1.d1(time, s1, s2) aligned values (1, 1, true)
flush
delete timeseries root.sg1.d1.s2
insert into root.sg1.d1(time, s1, s2) aligned values (10, 10, 100)
flush
select s1, s2 from root.sg1.d1
