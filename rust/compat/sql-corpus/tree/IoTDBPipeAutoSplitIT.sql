drop pipe if exists a2b_history
drop pipe if exists a2b_realtime
drop pipe if exists a2b1
drop pipe if exists a2b2
drop pipe if exists a2b3
insert into root.test.device(time, field) values(0,1),(1,2)
delete from root.test.device.* where time == 0
select * from root.test.device
