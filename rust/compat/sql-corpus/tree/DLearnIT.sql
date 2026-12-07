create database root.vehicle
create timeseries root.vehicle.d1.s1 with datatype=int32, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d1.s2 with datatype=int64, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d1.s3 with datatype=float, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d1.s4 with datatype=double, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d2.s1 with datatype=int32, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d2.s2 with datatype=int64, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d2.s3 with datatype=float, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d2.s4 with datatype=double, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d3.s1 with datatype=int32, encoding=plain, compression=uncompressed
create function iqr as 'org.apache.iotdb.library.anomaly.UDTFIQR'
create function ar as 'org.apache.iotdb.library.dlearn.UDTFAR'
create function cluster as 'org.apache.iotdb.library.dlearn.UDTFCluster'
select ar(d1.s1, "p"="2") from root.vehicle
select ar(d2.s1, "p"="2") from root.vehicle
select ar(d1.s2, "p"="2") from root.vehicle
select ar(d2.s2, "p"="2") from root.vehicle
select ar(d1.s3, "p"="2") from root.vehicle
select ar(d2.s3, "p"="2") from root.vehicle
select ar(d1.s4, "p"="2") from root.vehicle
select ar(d2.s4, "p"="2") from root.vehicle
select cluster(d3.s1, 'l'='3', 'k'='2', 'method'='kmeans', 'norm'='false', 'maxiter'='50', 'output'='label') from root.vehicle
select cluster(d3.s1, 'l'='3', 'k'='2', 'method'='kshape', 'norm'='true', 'maxiter'='50', 'output'='label') from root.vehicle
select cluster(d3.s1, 'l'='3', 'k'='2', 'method'='medoidshape', 'norm'='true', 'sample_rate'='1', 'maxiter'='50', 'output'='label') from root.vehicle
