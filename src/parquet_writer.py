"""Compressed Parquet. Native Spark writer or Windows local Arrow adapter."""
from pathlib import Path
from collections import defaultdict
import os
from pyspark.sql.types import StringType,IntegerType,LongType,DecimalType,TimestampType,DateType,BooleanType

def arrow_schema(df,part):
    import pyarrow as pa
    def dtype(t):
        if isinstance(t,StringType):return pa.string()
        if isinstance(t,IntegerType):return pa.int32()
        if isinstance(t,LongType):return pa.int64()
        if isinstance(t,DecimalType):return pa.decimal128(t.precision,t.scale)
        if isinstance(t,TimestampType):return pa.timestamp("us")
        if isinstance(t,DateType):return pa.date32()
        if isinstance(t,BooleanType):return pa.bool_()
        raise TypeError(str(t))
    return pa.schema([(f.name,dtype(f.dataType)) for f in df.schema.fields if f.name!=part])

def write_parquet(df,path,mode="auto",partition="event_date"):
    path=Path(path)
    if path.exists():
        raise FileExistsError(path)
    part=partition if partition in df.columns else None
    if mode=="auto":
        mode="arrow" if os.name=="nt" else "spark"
    if mode=="spark":
        writer=df.write.mode("errorifexists").option("compression","snappy")
        if part:
            writer=writer.partitionBy(part)
        writer.parquet(str(path.resolve()))
        return "Spark native Snappy Parquet"
    if mode!="arrow":
        raise ValueError("Unknown Parquet writer")
    # Streaming local writer: maintain bounded per-partition buffers, no toPandas.
    import pyarrow as pa
    import pyarrow.parquet as pq
    schema=arrow_schema(df,part)
    path.mkdir(parents=True,exist_ok=False)
    buffers=defaultdict(list)
    counters=defaultdict(int)
    def flush(key):
        rows=buffers.pop(key,[])
        if not rows:return
        out=path/(f"{part}={key}" if part else "")
        out.mkdir(parents=True,exist_ok=True)
        name=out/f"part-{counters[key]:05d}.parquet"
        counters[key]+=1
        pq.write_table(pa.Table.from_pylist(rows,schema=schema),name,compression="snappy")
    # Spark formats timestamps in configured UTC, avoiding Python's local timezone.
    from datetime import datetime
    from pyspark.sql import functions as F
    ts_fields=[f.name for f in df.schema.fields if isinstance(f.dataType,TimestampType)]
    output_df=df
    for name in ts_fields:
        output_df=output_df.withColumn(name,F.date_format(F.col(name),"yyyy-MM-dd HH:mm:ss.SSSSSS"))
    for row in output_df.toLocalIterator():
        item=row.asDict()
        for name in ts_fields:
            if item[name] is not None:item[name]=datetime.fromisoformat(item[name])
        key=str(item.pop(part)) if part else ""
        buffers[key].append(item)
        if len(buffers[key])>=5000:flush(key)
    for key in list(buffers):flush(key)
    if not counters:
        # Empty dataset has a physical schema even without a partition.
        pq.write_table(pa.Table.from_pylist([],schema=arrow_schema(df,None)),path/"part-00000.parquet",compression="snappy")
    return "Local Arrow Snappy Parquet (Spark-produced typed rows)"
