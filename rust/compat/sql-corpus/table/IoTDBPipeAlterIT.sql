stop pipe a2b
alter pipe a2b modify source ('table-name'='Test1','database-name'='Test1')
alter pipe a2b replace source ('capture.table'='true','''source'='iotdb-source', 'table-name'='test','database-name'='test')
alter pipe a2b modify sink ('sink.batch.enable'='false')
start pipe a2b
alter pipe a2b modify sink ('connector.batch.enable'='true')
alter pipe a2b modify source ()
alter pipe a2b replace source ()
alter pipe a2b replace processor ()
alter pipe a2b modify sink ()
flush
flush
alter pipe a2b modify source('source' = 'iotdb-source','database-name'='test1', 'table-name'='test1', 'mode.streaming'='true', 'source.inclusion'='data.insert') modify sink ('batch.enable'='true')
