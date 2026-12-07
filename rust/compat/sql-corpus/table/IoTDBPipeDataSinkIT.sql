flush
flush
insert into root.vehicle.d0(time, s1) values (0, 1)
flush
insert into root.vehicle.d0(time, s1) values (1, 1)
flush
select * from root.vehicle.**
flush
flush
insert into root.vehicle.d0(time, s1) values (1, 1)
flush
insert into root.vehicle.d0(time, s1) values (2, 1)
flush
select * from root.vehicle.**
insert into root.vehicle.d0(time, s1) values (4, 1)
insert into root.vehicle.d0(time, s1) values (3, 1), (0, 1)
flush
select * from root.vehicle.**
insert into root.vehicle.d0(time, s1) values (1, 1)
flush
flush
flush
insert into root.vehicle.d0(time, s1) values (1, 1)
flush
insert into root.vehicle.d0(time, s1) values (2, 1)
flush
select * from root.vehicle.**
insert into root.vehicle.d0(time, s1) values (4, 1)
insert into root.vehicle.d0(time, s1) values (3, 1), (0, 1)
flush
select * from root.vehicle.**
insert into root.vehicle.d0(time, s1) values (1, 1)
flush
insert into root.vehicle.d0(time, s1) values (2, 1)
flush
select * from root.vehicle.**
