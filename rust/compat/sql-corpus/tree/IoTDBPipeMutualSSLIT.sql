insert into root.pipe_mtls.d1(time, s1) values (1, 11)
insert into root.pipe_mtls.d1(time, s1) values (2, 22)
flush
insert into root.pipe_mtls.d1(time, s1) values (3, 33)
flush
select s1 from root.pipe_mtls.d1
