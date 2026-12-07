create timeseries root.DevicePatternPullConsumeTsfile.d_2.s_0 int32
create timeseries root.DevicePatternPullConsumeTsfile.d_2.s_0 int32
create timeseries root.DevicePatternPullConsumeTsfile.d_2.s_1 double
create timeseries root.DevicePatternPullConsumeTsfile.d_2.s_1 double
insert into root.DevicePatternPullConsumeTsfile.d_2(time,s_0,s_1)values(1000,132,4567.89)
insert into root.test.DevicePatternPullConsumeTsfile.d_1(time,s_0,s_1)values(2000,232,567.891)
Create show topics
flush
show subscriptions after subscription
Show subscriptions after unsubscribe
show subscriptions after re-subscribing
