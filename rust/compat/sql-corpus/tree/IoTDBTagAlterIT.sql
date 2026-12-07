create timeseries root.turbine.d1.s1(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('tag1'='v1', 'tag2'='v2') attributes('attr1'='v1', 'attr2'='v2')
show timeseries root.turbine.**
ALTER timeseries root.turbine.d1.s1 RENAME tag3 TO 'tagNew3'
ALTER timeseries root.turbine.d1.s1 RENAME 'tag1' TO 'tag2'
ALTER timeseries root.turbine.d1.s1 RENAME 'tag1' TO 'tagNew1'
show timeseries root.turbine.**
create timeseries root.turbine.d1.s1(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('tag1'='v1', 'tag2'='v2') attributes('attr1'='v1', 'attr2'='v2')
show timeseries root.turbine.**
ALTER timeseries root.turbine.d1.s1 SET 'tag3'='v3'
ALTER timeseries root.turbine.d1.s1 SET 'tag1'='newV1', 'attr2'='newV2'
show timeseries root.turbine.**
create timeseries root.turbine.d1.s1(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('tag1'='v1', 'tag2'='v2') attributes('attr1'='v1', 'attr2'='v2')
show timeseries root.turbine.**
ALTER timeseries root.turbine.d1.s1 DROP attr1,'tag1'
show timeseries root.turbine.**
show timeseries where TAGS(tag1)='v1'
create timeseries root.turbine.d1.s1(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('tag1'='v1', 'tag2'='v2') attributes('attr1'='v1', 'attr2'='v2')
show timeseries root.turbine.**
ALTER timeseries root.turbine.d1.s1 ADD TAGS 'tag3'='v3', 'tag4'='v4'
show timeseries where TAGS(tag3)='v3'
create timeseries root.turbine.d1.s1(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('tag1'='v1', 'tag2'='v2') attributes('attr1'='v1', 'attr2'='v2')
show timeseries root.turbine.**
ALTER timeseries root.turbine.d1.s1 ADD ATTRIBUTES 'attr3'='v3', 'attr4'='v4'
show timeseries root.turbine.**
create timeseries root.turbine.d1.s1(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('tag1'='v1', 'tag2'='v2') attributes('attr1'='v1', 'attr2'='v2')
show timeseries root.turbine.**
ALTER timeseries root.turbine.d1.s1 UPSERT TAGS('tag3'='v3', 'tag2'='newV2')
show timeseries where TAGS(tag3)='v3'
ALTER timeseries root.turbine.d1.s1 UPSERT TAGS('tag1'='newV1', 'tag3'='newV3') ATTRIBUTES('attr1'='newA1', 'attr3'='v3')
show timeseries where TAGS(tag3)='newV3'
show timeseries where TAGS(tag3)='v3'
create timeseries root.turbine.d1.s1(a1) with datatype=FLOAT, encoding=RLE, compression=SNAPPY
create timeseries root.turbine.d1.s2 with datatype=INT32, encoding=RLE
alter timeseries root.turbine.d1.s2 upsert alias=s1
alter timeseries root.turbine.d1.s2 upsert alias=a1
