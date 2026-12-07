create aligned timeseries root.test.MiddleMatchPatternPullConsumerDataSet.d_1(s_0 int64,s_1 double)
create aligned timeseries root.test.MiddleMatchPatternPullConsumerDataSet.d_1(s_0 int64,s_1 double)
create timeseries root.MiddleMatchPatternPullConsumerDataSet.d_2.s_0 int32
create timeseries root.MiddleMatchPatternPullConsumerDataSet.d_2.s_0 int32
create timeseries root.MiddleMatchPatternPullConsumerDataSet.d_2.s_1 float
create timeseries root.MiddleMatchPatternPullConsumerDataSet.d_2.s_1 float
insert into root.MiddleMatchPatternPullConsumerDataSet.d_2(time,s_0,s_1)values(1000,132,4567.89)
insert into root.test.MiddleMatchPatternPullConsumerDataSet.d_1(time,s_0,s_1)values(2000,232,567.891)
Create show topics
show subscriptions after subscription
select count(s_0) from root.test.MiddleMatchPatternPullConsumerDataSet.d_1
select count(s_0) from root.MiddleMatchPatternPullConsumerDataSet.d_2
select count(s_0) from root.test.MiddleMatchPatternPullConsumerDataSet.d_1
select count(s_0) from root.MiddleMatchPatternPullConsumerDataSet.d_2
select count(s_0) from root.test.MiddleMatchPatternPullConsumerDataSet.d_1
select count(s_0) from root.MiddleMatchPatternPullConsumerDataSet.d_2
show subscriptions after re-subscribing
