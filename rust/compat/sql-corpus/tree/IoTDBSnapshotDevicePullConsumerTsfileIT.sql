create aligned timeseries root.test.SnapshotDevicePullConsumerTsfile.d_1(s_0 int64,s_1 double)
create aligned timeseries root.test.SnapshotDevicePullConsumerTsfile.d_1(s_0 int64,s_1 double)
create timeseries root.SnapshotDevicePullConsumerTsfile.d_2.s_0 int32
create timeseries root.SnapshotDevicePullConsumerTsfile.d_2.s_0 int32
create timeseries root.SnapshotDevicePullConsumerTsfile.d_2.s_1 double
create timeseries root.SnapshotDevicePullConsumerTsfile.d_2.s_1 double
insert into root.SnapshotDevicePullConsumerTsfile.d_2(time,s_0,s_1)values(1000,132,4567.89)
insert into root.test.SnapshotDevicePullConsumerTsfile.d_1(time,s_0,s_1)values(2000,232,567.891)
Create show topics
flush
show subscriptions after subscription
Show subscriptions after unsubscription
show subscriptions after re-subscribing
