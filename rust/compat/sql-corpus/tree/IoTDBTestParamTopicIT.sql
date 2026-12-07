create timeseries root.testClient.d_1.s_0 int32
create timeseries root.testClient.d_1.s_0 int32
insert into root.testClient.d_1(time, s_0) values(1677628800000,33)
select count(s_0) from root.testClient.d_1
