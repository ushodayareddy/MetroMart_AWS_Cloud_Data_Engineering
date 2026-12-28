"""Spark validation and deterministic deduplication. Rejected rows retain provenance."""
from pyspark.sql import functions as F, Window
from pyspark.sql.types import StructType, StructField, StringType, LongType

def validate(spark, rows, dataset, spec, customer_keys=None):
    fields = list(spec["fields"])
    stage = StructType([StructField(c,StringType(),True) for c in fields] +
                       [StructField("_source",StringType()),StructField("_row_number",LongType()),StructField("_raw",StringType())])
    df = spark.createDataFrame(rows, stage)
    issues = []
    upper = set(spec.get("enums",{}))
    for name, kind in spec["fields"].items():
        text = F.trim(F.col(name))
        blank = text.isNull() | (text == "")
        if name not in spec.get("optional",[]):
            issues.append((blank, f"MISSING_{name.upper()}"))
        if kind == "timestamp":
            # A timestamp without offset is ambiguous in this UTC contract.
            df = df.withColumn("_typed_"+name,F.when(text.rlike(r"(Z|[+-][0-9]{2}:[0-9]{2})$"),F.expr(f"try_cast(`{name}` as timestamp)")))
        elif kind == "integer":
            df = df.withColumn("_typed_"+name,F.when(text.rlike(r"^[+-]?[0-9]+$"),F.expr(f"try_cast(`{name}` as int)")))
        elif kind == "money":
            df = df.withColumn("_typed_"+name,F.when(text.rlike(r"^[+-]?[0-9]+(\.[0-9]{1,2})?$"),F.expr(f"try_cast(`{name}` as decimal(18,2))")))
        else:
            df = df.withColumn("_typed_"+name,F.when(~blank,F.upper(text) if name in upper else text))
        if kind != "string":
            issues.append((~blank & F.col("_typed_"+name).isNull(),f"INVALID_{name.upper()}_TYPE"))
    for name, permitted in spec.get("enums",{}).items():
        c=F.col("_typed_"+name)
        issues.append((c.isNotNull() & ~c.isin(permitted),f"INVALID_{name.upper()}"))
    t=lambda name:F.col("_typed_"+name)
    if dataset=="orders":
        issues += [(t("quantity")<=0,"NONPOSITIVE_QUANTITY"),(t("unit_price")<0,"NEGATIVE_UNIT_PRICE"),
                   (t("discount")<0,"NEGATIVE_DISCOUNT"),((t("quantity")>0) & (t("unit_price")>=0) & (t("discount")>t("quantity")*t("unit_price")),"DISCOUNT_EXCEEDS_GROSS")]
    elif dataset=="payments":
        issues.append((t("payment_amount")<0,"NEGATIVE_PAYMENT_AMOUNT"))
    elif dataset=="inventory_events":
        issues.append((((t("event_type")=="IN") & (t("stock_change")<=0)) | ((t("event_type")=="OUT") & (t("stock_change")>=0)), "INVALID_STOCK_DIRECTION"))
    # Prepare array of reason codes before dropping raw string fields.
    df=df.withColumn("_reasons",F.filter(F.array(*[F.when(condition,F.lit(reason)) for condition,reason in issues]),lambda x:x.isNotNull()))
    df=df.select(*[F.col("_typed_"+n).alias(n) for n in fields],"_source","_row_number","_raw","_reasons")
    if dataset=="orders" and customer_keys is not None:
        keys=customer_keys.select(F.col("customer_id").alias("_known_customer")).distinct()
        df=df.join(F.broadcast(keys),df.customer_id==keys._known_customer,"left")
        df=df.withColumn("_reasons",F.when(F.col("customer_id").isNotNull() & F.col("_known_customer").isNull(),F.concat("_reasons",F.array(F.lit("UNKNOWN_CUSTOMER_ID")))).otherwise(F.col("_reasons"))).drop("_known_customer")
    df=df.persist()
    bad=df.filter(F.size("_reasons")>0)
    good=df.filter(F.size("_reasons")==0).drop("_reasons")
    # Latest valid event wins; digest tie-break is deterministic, then stable source/line.
    good=good.withColumn("_digest",F.sha2(F.to_json(F.struct(*[F.col(n) for n in fields]),{"ignoreNullFields":"false"}),256))
    sort=([F.col(spec["timestamp"]).desc_nulls_last()] if spec.get("timestamp") else [])+[F.col("_digest").asc(),F.col("_source").asc(),F.col("_row_number").asc()]
    w=Window.partitionBy(spec["key"]).orderBy(*sort)
    ranked=good.withColumn("_rank",F.row_number().over(w)).withColumn("_winner_digest",F.first("_digest").over(w)).persist()
    dup=ranked.filter(F.col("_rank")>1).withColumn("_reasons",F.array(F.when(F.col("_digest")==F.col("_winner_digest"),F.lit("DUPLICATE_BUSINESS_KEY")).otherwise(F.lit("CONFLICTING_BUSINESS_KEY_SUPERSEDED"))))
    rejection_cols=["_source","_row_number","_raw","_reasons"]
    rejected=bad.select(*rejection_cols).unionByName(dup.select(*rejection_cols))
    accepted=ranked.filter(F.col("_rank")==1).select(*[f for f in fields if f not in spec.get("sensitive",[])])
    if dataset=="orders":
        accepted=accepted.withColumn("gross_amount",(F.col("quantity")*F.col("unit_price")).cast("decimal(30,2)")).withColumn("net_amount",(F.col("gross_amount")-F.col("discount")).cast("decimal(30,2)"))
    if spec.get("timestamp"):
        accepted=accepted.withColumn("event_date",F.to_date(F.col(spec["timestamp"])))
    return accepted,rejected,(df,ranked)

def audit_rejects(df,dataset,spec=None):
    sensitive = bool((spec or {}).get("sensitive")) or dataset == "customers"
    return [{"dataset":dataset,"source":r["_source"],"row_number":r["_row_number"],
             "reason":";".join(r["_reasons"]),
             "raw":"[REDACTED: sensitive dataset; see restricted immutable raw]" if sensitive else r["_raw"]}
            for r in df.toLocalIterator()]
