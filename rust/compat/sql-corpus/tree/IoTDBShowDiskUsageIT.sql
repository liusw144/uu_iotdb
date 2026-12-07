insert into root.test.d0(time,s0,s1) aligned values (-1,1,1)
flush
show disk_usage from root.test.**
show disk_usage from root.test.** limit 2
show disk_usage from root.test.** order by TimePartition desc
show disk_usage from root.test.** where TimePartition < 0 or DataNodeId >= 2
show disk_usage from root.test.** order by TimePartition desc limit 2
