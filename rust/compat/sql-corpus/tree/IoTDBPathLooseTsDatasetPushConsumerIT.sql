create aligned timeseries root.PathLooseTsDatasetPushConsumer.d_2(s_0 int32,s_1 float)
create aligned timeseries root.PathLooseTsDatasetPushConsumer.d_2(s_0 int32,s_1 float)
insert into root.PathLooseTsDatasetPushConsumer.d_2(time,s_0,s_1)values(1000,132,4567.89)
insert into root.test.PathLooseTsDatasetPushConsumer.d_1(time,s_0,s_1)values(2000,232,567.891)
create show topics
flush
show subscriptions after subscription
select count(s_0) from root.test.PathLooseTsDatasetPushConsumer.d_1
select count(s_0) from root.PathLooseTsDatasetPushConsumer.d_2
select count(s_0) from root.test.PathLooseTsDatasetPushConsumer.d_1
select count(s_0) from root.PathLooseTsDatasetPushConsumer.d_2
select count(s_0) from root.test.PathLooseTsDatasetPushConsumer.d_1
select count(s_0) from root.PathLooseTsDatasetPushConsumer.d_2
show subscriptions after re-subscribing
