set space quota timeseries=3 on root.sg0
create timeseries root.sg0.wf01.wt01.status0 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg0.wf01.wt01.status1 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg0.wf01.wt01.status2 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg0.wf01.wt01.status3 with datatype=BOOLEAN,encoding=PLAIN
set space quota devices=3 on root.sg0
create timeseries root.sg0.wf01.wt01.status0 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg0.wf02.wt01.status0 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg0.wf03.wt01.status0 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg0.wf04.wt01.status0 with datatype=BOOLEAN,encoding=PLAIN
set space quota timeseries=3 on root.sg0
create timeseries root.sg0.wf01.wt01.status0 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg0.wf01.wt01.status1 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg0.wf01.wt01.status2 with datatype=BOOLEAN,encoding=PLAIN
set space quota timeseries=4 on root.sg0
create timeseries root.sg0.wf01.wt01.status3 with datatype=BOOLEAN,encoding=PLAIN
set space quota devices=3 on root.sg1
create timeseries root.sg1.wf01.wt01.status0 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg1.wf02.wt01.status0 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg1.wf03.wt01.status0 with datatype=BOOLEAN,encoding=PLAIN
set space quota devices=4 on root.sg1
create timeseries root.sg1.wf04.wt01.status0 with datatype=BOOLEAN,encoding=PLAIN
set space quota disk=100M on root.sg2
set space quota disk=200M on root.sg2
set space quota timeseries=3 on root.sg0
create timeseries root.sg0.wf01.wt01.status0 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg0.wf01.wt01.status1 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg0.wf01.wt01.status2 with datatype=BOOLEAN,encoding=PLAIN
set space quota timeseries=2 on root.sg0
set space quota devices=3 on root.sg1
create timeseries root.sg1.wf01.wt01.status0 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg1.wf02.wt01.status0 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg1.wf03.wt01.status0 with datatype=BOOLEAN,encoding=PLAIN
set space quota devices=2 on root.sg1
set space quota timeseries=0 on root.sg0
set space quota devices=0 on root.sg1
set space quota disk=0M on root.sg2
set space quota timeseries=0,devices=0,disk=0M on root.sg3
set space quota timeseries=2 on root.sg0
set space quota timeseries='unlimited' on root.sg0
set space quota devices=2 on root.sg1
set space quota devices='unlimited' on root.sg1
set space quota disk=10M on root.sg2
set space quota disk='unlimited' on root.sg2
set space quota timeseries=2,devices=2,disk=10M on root.sg3
set space quota timeseries='unlimited',devices='unlimited',disk='unlimited' on root.sg3
set space quota devices=3,timeseries=5 on root.sg0
create timeseries root.sg0.wf01.wt01.status0 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg0.wf01.wt02.status0 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg0.wf01.wt03.status0 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg0.wf01.wt04.status0 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg0.wf01.wt01.status1 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg0.wf01.wt01.status2 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg0.wf01.wt01.status3 with datatype=BOOLEAN,encoding=PLAIN
set space quota devices=4,timeseries=6 on root.sg0
create timeseries root.sg0.wf01.wt05.status0 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg0.wf01.wt01.status5 with datatype=BOOLEAN,encoding=PLAIN
set space quota devices='unlimited',timeseries='unlimited' on root.sg0
create timeseries root.sg0.wf01.wt06.status0 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg0.wf01.wt01.status6 with datatype=BOOLEAN,encoding=PLAIN
set space quota devices=3,timeseries=5,disk='100M' on root.sg0
create timeseries root.sg0.wf01.wt01.status0 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg0.wf01.wt02.status0 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg0.wf01.wt02.status1 with datatype=BOOLEAN,encoding=PLAIN
show space quota root.sg0
set space quota disk='100K' on root.sg0
set space quota disk='100M' on root.sg0
show space quota root.sg0
set space quota disk='100G' on root.sg1
show space quota root.sg1
set space quota disk='100T' on root.sg2
show space quota root.sg2
set space quota disk='100P' on root.sg3
show space quota root.sg3
create timeseries root.sg0.wf01.wt01.status0 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg0.wf02.wt01.status0 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg0.wf03.wt01.status0 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg0.wf04.wt01.status0 with datatype=BOOLEAN,encoding=PLAIN
create timeseries root.sg0.wf05.wt01.status0 with datatype=BOOLEAN,encoding=PLAIN
set space quota devices=5 on root.sg0
set space quota disk='5g' on root.sg0
set space quota devices=10 on root.sg0
set space quota timeseries=-5 on root.sg0
set space quota devices=-6 on root.sg1
set space quota disk='-7M' on root.sg2
set space quota timeseries=-5,devices=6,disk=0M on root.sg3
set space quota timeserie=5 on root.sg0
set space quota devices=3,timeseries=5,disk='100M' on root.sg1,root.sg2
show space quota
set space quota devices='unlimited',timeseries='unlimited',disk='unlimited' on root.sg1
show space quota root.sg1
set space quota devices=3,timeseries=5,disk='100M' on root.sg4,root.sg5
show space quota root.sg4,root.sg5
