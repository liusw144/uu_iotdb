create timeseries root.test.AllTsfilePullConsumerSnapshot.d_2.s_0 int32
create timeseries root.test.AllTsfilePullConsumerSnapshot.d_2.s_0 int32
create timeseries root.test.AllTsfilePullConsumerSnapshot.d_2.s_1 double
create timeseries root.test.AllTsfilePullConsumerSnapshot.d_2.s_1 double
insert into root.test.AllTsfilePullConsumerSnapshot.d_2(time,s_0,s_1)values(1000,132,4567.89)
Create show topics
flush
show subscriptions after subscription
show subscriptions after re-subscribing
