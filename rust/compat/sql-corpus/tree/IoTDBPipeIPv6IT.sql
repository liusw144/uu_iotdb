insert into root.ipv6_async.d1(time, s1) values (1, 1)
insert into root.ipv6_sync.d1(time, s1) values (1, 1)
flush
select count(s1) from root.ipv6_async.d1
select count(s1) from root.ipv6_sync.d1
