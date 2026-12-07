count databases root.ln*
ALTER timeSeries root.ln.wf01.GPS.status0 UPSERT ALIAS=newAlias TAGS(tag3=v3) ATTRIBUTES(attr4=v4)
show timeSeries root.ln.wf01.GPS.status0
count timeSeries root.ln.**
