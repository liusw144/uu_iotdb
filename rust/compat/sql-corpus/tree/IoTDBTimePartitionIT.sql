INSERT INTO root.sg1.d1(timestamp,speed,temperature) values(0, 1, 2)
INSERT INTO root.sg1.d1(timestamp,speed,temperature) values(1000, 1, 2)
INSERT INTO root.sg1.d1(timestamp,speed,temperature) values(3601000, 1, 2)
show timePartition where database = root.sg1
