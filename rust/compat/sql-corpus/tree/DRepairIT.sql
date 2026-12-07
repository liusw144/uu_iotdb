create database root.vehicle
create timeseries root.vehicle.d1.s1 with datatype=int32, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d2.s1 with datatype=int64, encoding=plain, compression=uncompressed
create timeseries root.vehicle.d3.s1 with datatype=float, encoding=plain, compression=uncompressed
create function timestamprepair as 'org.apache.iotdb.library.drepair.UDTFTimestampRepair'
create function valuefill as 'org.apache.iotdb.library.drepair.UDTFValueFill'
create function valuerepair as 'org.apache.iotdb.library.drepair.UDTFValueRepair'
select timestamprepair(d1.s1,'method'='median') from root.vehicle
select timestamprepair(d1.s1,'method'='mode') from root.vehicle
select timestamprepair(d1.s1,'method'='cluster') from root.vehicle
select valuefill(d2.s1,'method'='previous') from root.vehicle
select valuefill(d2.s1,'method'='linear') from root.vehicle
select valuefill(d2.s1,'method'='likelihood') from root.vehicle
select valuefill(d2.s1,'method'='ar') from root.vehicle
select valuefill(d2.s1,'method'='mean') from root.vehicle
select valuefill(d2.s1,'method'='screen') from root.vehicle
select valuerepair(d3.s1,'method'='screen') from root.vehicle
select valuerepair(d3.s1,'method'='lsgreedy') from root.vehicle
