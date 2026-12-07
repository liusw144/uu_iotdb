delete from root.sg.aligned.** where time >= 1 and time <= 3
delete from root.sg.aligned.d1.* where time = 20
delete from root.sg.aligned.d2.* where time = 30
delete from root.** where time >=9 and time <=15
delete from root.sg.unaligned.** where time >= 20 and time <= 30
delete from root.sg.aligned.** where time > 40 and time <= 43
delete from root.sg.unaligned.d2.* where time > 40 and time <= 43
show devices where time < 5
count devices where time < 5
show timeseries where time < 5
count timeseries where time < 5
show devices where time < 31 and time > 15
count devices where time < 31 and time > 15
show timeseries where time < 31 and time > 15
count timeseries where time < 31 and time > 15
show devices where time > 7 and time < 20
count devices where time > 7 and time < 20
show timeseries where time > 7 and time < 20
count timeseries where time > 7 and time < 20
show devices root.sg.** where time > 40
count devices root.sg.** where time > 40
show timeseries root.sg.** where time > 40
count timeseries root.sg.** where time > 40
