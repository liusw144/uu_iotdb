INSERT INTO root.sg.d1(timestamp,speed,temperature) values(101, 3, 4)
select count(speed), count(temperature) from root.sg.d1
