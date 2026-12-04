from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(name="gold_ticket_summary")
def gold_ticket_summary():


    tickets = spark.read.table("silver_tickets")


    subscribers = spark.read.table("silver_subscribers")


    df = tickets.join(
        subscribers.select(
            "subscriber_id",
            "region"
        ),
        on="subscriber_id",
        how="left"
    )


    df = (
        df
        .withColumn(
            "created_month",
            F.trunc("created_date", "month")
        )
        .withColumn(
            "region",
            F.coalesce(F.col("region"), F.lit("Unknown"))
        )
    )


    status = F.col("ticket_status")


    result = (
        df
        .groupBy(
            "created_month",
            "region",
            "category"
        )
        .agg(
            F.count("ticket_id").alias("total_tickets"),
            F.countDistinct("subscriber_id").alias("subscribers_with_tickets"),
            F.sum(
                F.when(status == "RESOLVED", 1).otherwise(0)
            ).alias("resolved_tickets"),
            F.sum(
                F.when(status == "OPEN", 1).otherwise(0)
            ).alias("open_tickets"),
            F.sum(
                F.when(status == "ESCALATED", 1).otherwise(0)
            ).alias("escalated_tickets"),
            F.sum(
                F.when(F.col("priority") == "HIGH", 1).otherwise(0)
            ).alias("high_priority_tickets"),
            F.round(
                F.sum("resolution_hours"), 2
            ).alias("total_resolution_hours")
        )
        .withColumn(
            "avg_resolution_hours",
            F.when(
                F.col("resolved_tickets") > 0,
                F.round(
                    F.col("total_resolution_hours") /
                    F.col("resolved_tickets"),
                    2
                )
            ).otherwise(0)
        )
    )


    return result
