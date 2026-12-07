create aligned timeseries root.LooseAllTsDatasetPushConsumer.d_2(s_0 int32,s_1 float)
create aligned timeseries root.LooseAllTsDatasetPushConsumer.d_2(s_0 int32,s_1 float)
insert into root.LooseAllTsDatasetPushConsumer.d_2(time,s_0,s_1)values(1000,132,4567.89)
insert into root.test.LooseAllTsDatasetPushConsumer.d_1(time,s_0,s_1)values(2000,232,567.891)
Create show topics
flush
flush
show subscriptions after subscription
flush
select count(s_0) from root.LooseAllTsDatasetPushConsumer.d_2
show subscriptions after re-subscribing
flush
select count(s_0) from root.LooseAllTsDatasetPushConsumer.d_2
