INSERT INTO root.turbine.d1(timestamp,s1) values(1,1)
INSERT INTO root.turbine.d1(timestamp,s1) values(2,2)
INSERT INTO root.turbine.d1(timestamp,s1) values(3,3)
INSERT INTO root.turbine.d1(timestamp,s1) values(4,4)
INSERT INTO root.turbine.d1(timestamp,s1) values(5,5)
flush
delete from root.turbine.d1.s1 where time < 3
select count(**) from root
