create aligned timeseries root.test.DefaultPatternTsfilePushConsumer.d_1(s_0 int64,s_1 double)
create aligned timeseries root.test.DefaultPatternTsfilePushConsumer.d_1(s_0 int64,s_1 double)
create aligned timeseries root.DefaultPatternTsfilePushConsumer.d_2(s_0 int32,s_1 float)
create aligned timeseries root.DefaultPatternTsfilePushConsumer.d_2(s_0 int32,s_1 float)
insert into root.DefaultPatternTsfilePushConsumer.d_2(time,s_0,s_1)values(1000,132,4567.89)
insert into root.test.DefaultPatternTsfilePushConsumer.d_1(time,s_0,s_1)values(2000,232,567.891)
create show topics
flush
show subscriptions after subscription
show subscriptions after re-subscribing
