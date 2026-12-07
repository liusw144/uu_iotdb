create pipe p1
create pipe p2 with source ('source'='iotdb-source')
create pipe p3 with source ('source'='iotdb-source') with processor ('processor'='do-nothing-processor')
create pipe p1('sink'='do-nothing-sink')
create pipePlugin TestProcessor as 'org.apache.iotdb.db.pipe.example.TestProcessor' USING URI 'xxx'
create pipePlugin TestProcessor as 'org.apache.iotdb.db.pipe.example.TestProcessor' USING URI 'file:.*'
drop pipePlugin test_processor
drop pipePlugin `Do-Nothing-Sink`
show pipeplugins
