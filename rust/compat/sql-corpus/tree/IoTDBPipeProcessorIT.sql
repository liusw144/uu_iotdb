insert into root.vehicle.d0(time, s1) values (0, 1)
delete from root.**
insert into root.vehicle.d0(time, s1) values (0, 1)
insert into root.vehicle.d0(time, s1) values (10000, 2)
insert into root.vehicle.d0(time, s1) values (19999, 3)
insert into root.vehicle.d0(time, s1) values (20000, 4)
insert into root.vehicle.d0(time, s1) values (20001, 5)
insert into root.vehicle.d0(time, s1) values (45000, 6)
flush
select * from root.vehicle.**
