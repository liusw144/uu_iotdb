create aligned timeseries root.test.DevicePatternPullConsumerDataSet.d_1(s_0 int64,s_1 double)
create aligned timeseries root.test.DevicePatternPullConsumerDataSet.d_1(s_0 int64,s_1 double)
insert into root.test.DevicePatternPullConsumerDataSet.d_1(time,s_0,s_1)values(2000,232,567.891)
Create show topics
flush
show subscriptions after subscription
select count(s_0) from root.test.DevicePatternPullConsumerDataSet.d_1
show subscriptions after re-subscribing
