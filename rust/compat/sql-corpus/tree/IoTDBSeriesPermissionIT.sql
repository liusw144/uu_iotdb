DELETE DATABASE root.test
DELETE DATABASE root.test1
DELETE DATABASE root.test3
DELETE DATABASE root.sg
create timeseries root.test.d1.s1 with dataType = int32
ALTER timeseries root.test.d1.s1 ADD TAGS tag3=v3
drop timeseries root.test.d1.s1
drop timeseries root.test.d1.s1, root.test.**
set TTL to root.test.** 10000
unset TTL to root.test.**
alter timeseries root.test.d1.s1 set data type float
create timeseries root.test.d1.s1 with dataType = int32
create timeseries root.test.d1.s1 with dataType = int32
ALTER timeseries root.test.d1.s1 ADD TAGS tag3=v3
alter timeseries root.test.d1.s1 set data type float
drop timeseries root.test.d1.s1
set TTL to root.test.** 10000
unset TTL to root.test.**
create timeseries root.test.d1.s1 with dataType = int32
create timeseries root.test1.d1.s1 with dataType = int32
create timeseries root.test1.d2.s1 with dataType = int32
create timeseries root.test3.d1.s1 with dataType = int32
set TTL to root.test 10000
show timeseries
show timeseries
count timeseries root.test.**
show databases
count databases
show devices
show devices
count devices
count devices root.test1.**
show child paths
show child nodes root
count nodes root.** level=1
count nodes root.** level=2
show all ttl
insert into root.sg.d1(time,s1,s2) values(1,1,1)
delete from root.sg.d1.s1, root.sg.d1.s2
insert into root.sg.d1(time,s1,s2) values(1,1,1)
delete from root.sg.d1.s1, root.sg.d1.s2
insert into root.sg.d1(time,s1,s2) values(1,1,1)
insert into root.sg.d1(time,s1,s2) values(1,1,1)
insert into root.test.d1(time,s1) values(1,1)
insert into root.test1.d1(time,s1) values(2,2)
insert into root.test1.d2(time,s1) values(2,2)
select * from root.test1.**
select * from root.test.**
select * from root.test.**,root.test1.**
create user ttl_scope_user 'test123123456'
set ttl to root.ttl_scope_a 3600000
set ttl to root.ttl_scope_b 7200000
show ttl on root.ttl_scope_a.g_0.**
set ttl to root.ttl_scope_a.g_0.** 10000
show ttl on root.ttl_scope_a.g_0.**
show ttl on root.*.**
grant READ_SCHEMA on root.ttl_scope_a.** to user ttl_scope_user
show ttl on root.*.**
show ttl on root.ttl_*.**
show all ttl
show ttl on root.*.g_*.**
show ttl on root.ttl_*.g_0.**
show ttl on root.ttl_scope_b.**
revoke READ_SCHEMA on root.ttl_scope_a.** from user ttl_scope_user
grant READ_SCHEMA on root.ttl_scope_a.g_0.** to user ttl_scope_user
show ttl on root.*.**
show ttl on root.ttl_*.**
drop user ttl_scope_user
unset ttl from root.ttl_scope_a.g_0.**
unset ttl from root.ttl_scope_a
unset ttl from root.ttl_scope_b
show all ttl
set ttl to root.test.** 1
unset ttl from root.test.**
show all ttl
grant WRITE_SCHEMA on root.test.** to user test2
set ttl to root.__audit.** 1
set ttl to root.test.** 1
show all ttl
unset ttl from root.test.**
