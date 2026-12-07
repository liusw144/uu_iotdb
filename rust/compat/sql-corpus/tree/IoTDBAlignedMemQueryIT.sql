insert into root.vehicle.d0(time,s0) aligned values (10,310)
insert into root.vehicle.d0(time,s3) aligned values (10,'text')
insert into root.vehicle.d0(time,s4) aligned values (10,true)
SELECT s0 FROM root.vehicle.d0
insert into root.vehicle.d1(time,s0,s1) aligned values (1,1,1)
insert into root.vehicle.d1(time,s0) aligned values (2,2)
insert into root.vehicle.d1(time,s1) aligned values (3,3)
SELECT s0 FROM root.vehicle.d1
flush
insert into root.vehicle.d1(time,s0,s1) aligned values (1,1,1)
insert into root.vehicle.d1(time,s0) aligned values (2,2)
insert into root.vehicle.d1(time,s1) aligned values (3,3)
SELECT s0 FROM root.vehicle.d1
