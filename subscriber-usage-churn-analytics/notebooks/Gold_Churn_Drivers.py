from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(name="gold_churn_drivers")
def gold_churn_drivers():


    subscribers = spark.read.table("silver_subscribers")


    plans = spark.read.table("silver_plans")


    usage = spark.read.table("silver_usage")


    tickets = spark.read.table("silver_tickets")


    usage_per_subscriber = (
        usage
        .groupBy("subscriber_id")
        .agg(
            F.avg("dropped_calls").alias("avg_dropped_calls"),
            F.avg("bill_amount").alias("avg_monthly_bill")
        )
    )


    tickets_per_subscriber = (
        tickets
        .groupBy("subscriber_id")
        .agg(
            F.count("ticket_id").alias("ticket_count"),
            F.sum(
                F.when(
                    F.col("ticket_status").isin("OPEN", "ESCALATED"),
                    1
                ).otherwise(0)
            ).alias("unresolved_tickets")
        )
    )


    df = (
        subscribers
        .join(
            plans.select("plan_id", "plan_type"),
            on="plan_id",
            how="left"
        )
        .join(usage_per_subscriber, on="subscriber_id", how="left")
        .join(tickets_per_subscriber, on="subscriber_id", how="left")
        .withColumn(
            "ticket_count",
            F.coalesce(F.col("ticket_count"), F.lit(0))
        )
        .withColumn(
            "unresolved_tickets",
            F.coalesce(F.col("unresolved_tickets"), F.lit(0))
        )
        .withColumn(
            "ticket_band",
            F.when(F.col("ticket_count") == 0, "NO_TICKETS")
            .when(F.col("ticket_count") <= 2, "1_TO_2_TICKETS")
            .otherwise("3_OR_MORE_TICKETS")
        )
        .withColumn(
            "network_band",
            F.when(F.col("avg_dropped_calls").isNull(), "NO_USAGE")
            .when(F.col("avg_dropped_calls") <= 2, "GOOD")
            .when(F.col("avg_dropped_calls") <= 4, "FAIR")
            .otherwise("POOR")
        )
        .withColumn(
            "is_churned",
            F.col("subscriber_status") == "CHURNED"
        )
        .withColumn(
            "plan_type",
            F.coalesce(F.col("plan_type"), F.lit("UNKNOWN"))
        )
    )


    result = (
        df
        .groupBy(
            "plan_type",
            "ticket_band",
            "network_band"
        )
        .agg(
            F.count("subscriber_id").alias("total_subscribers"),
            F.sum(
                F.when(F.col("is_churned"), 1).otherwise(0)
            ).alias("churned_subscribers"),
            F.sum("unresolved_tickets").alias("unresolved_tickets"),
            F.round(
                F.avg("avg_monthly_bill"), 2
            ).alias("avg_monthly_bill")
        )
        .withColumn(
            "churn_rate_percentage",
            F.when(
                F.col("total_subscribers") > 0,
                F.round(
                    F.col("churned_subscribers") /
                    F.col("total_subscribers") * 100,
                    2
                )
            ).otherwise(0)
        )
    )


    return result
