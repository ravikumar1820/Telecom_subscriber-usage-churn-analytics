from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(name="gold_churn_summary")
def gold_churn_summary():
    subscribers = spark.read.table("silver_subscribers")
    plans = spark.read.table("silver_plans")
    df = subscribers.join(
        plans.select(
            "plan_id",
            "plan_name",
            "plan_type"
        ),
        on="plan_id",
        how="left"
    )
    df = (
        df
        .withColumn(
            "is_churned",
            F.col("subscriber_status") == "CHURNED"
        )
        .withColumn(
            "plan_name",
            F.coalesce(F.col("plan_name"), F.lit("Unknown"))
        )
        .withColumn(
            "plan_type",
            F.coalesce(F.col("plan_type"), F.lit("UNKNOWN"))
        )
    )
    result = (
        df
        .groupBy(
            "region",
            "plan_type",
            "plan_name"
        )
        .agg(
            F.count("subscriber_id").alias("total_subscribers"),
            F.sum(
                F.when(F.col("is_churned"), 0).otherwise(1)
            ).alias("active_subscribers"),
            F.sum(
                F.when(F.col("is_churned"), 1).otherwise(0)
            ).alias("churned_subscribers"),
            F.sum(
                F.when(
                    F.col("is_churned") &
                    (F.col("churn_reason") == "PRICE"),
                    1
                ).otherwise(0)
            ).alias("churned_by_price"),
            F.sum(
                F.when(
                    F.col("is_churned") &
                    (F.col("churn_reason") == "NETWORK_QUALITY"),
                    1
                ).otherwise(0)
            ).alias("churned_by_network"),
            F.sum(
                F.when(
                    F.col("is_churned") &
                    (F.col("churn_reason") == "COMPETITOR_OFFER"),
                    1
                ).otherwise(0)
            ).alias("churned_by_competitor"),
            F.sum(
                F.when(
                    F.col("is_churned") &
                    (F.col("churn_reason") == "POOR_SERVICE"),
                    1
                ).otherwise(0)
            ).alias("churned_by_service"),
            F.sum(
                F.when(
                    F.col("is_churned") &
                    (F.col("churn_reason") == "RELOCATION"),
                    1
                ).otherwise(0)
            ).alias("churned_by_relocation")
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
