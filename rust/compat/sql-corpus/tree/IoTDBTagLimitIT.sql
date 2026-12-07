create database root.turbine
create timeseries root.turbine.d1.s1(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('oldTag1'='oldV1', 'tag2'='v2') attributes('att1'='a1', 'att2'='a2')
ALTER timeseries root.turbine.d1.s1 RENAME oldTag1 TO tag1
ALTER timeseries root.turbine.d1.s1 SET tag1=v1
ALTER timeseries root.turbine.d1.s1 ADD TAGS tag3=v3, tag4=v4, tag5=v5
ALTER timeseries root.turbine.d1.s1 DROP tag2, tag3
show timeseries root.turbine.**
