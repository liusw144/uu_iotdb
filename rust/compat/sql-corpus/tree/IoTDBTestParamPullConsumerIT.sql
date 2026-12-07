Create show topics
create user user02 'user02'
drop user user02
insert into root.TestParamPullConsumer.d_0(time,s_0,s_1) values (1,10,20),(1000,30,60)
flush
flush
flush
