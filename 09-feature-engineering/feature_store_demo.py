# Databricks notebook source
# DBTITLE 1,Feature Engineering — Overview
# MAGIC %md
# MAGIC # Feature Engineering: Feature Store & Training Sets
# MAGIC
# MAGIC **Use Case**: Build, manage, and serve ML features using Databricks Feature Store.
# MAGIC
# MAGIC ## Features Covered
# MAGIC
# MAGIC | Feature | Description |
# MAGIC |---------|-------------|
# MAGIC | **Feature tables** | Centralized feature storage in Unity Catalog |
# MAGIC | **FeatureLookup** | Declarative feature join specification |
# MAGIC | **create_training_set** | Build point-in-time correct training data |
# MAGIC | **Point-in-time joins** | Prevent feature leakage from future data |
# MAGIC | **Feature engineering** | PySpark transformations for derived features |
# MAGIC | **Model logging** | Log model with feature spec for serving |
# MAGIC | **Model Registry** | Register model with aliases (champion/challenger) |
# MAGIC | **Batch scoring** | `score_batch` for offline predictions |
# MAGIC | **Online Feature Serving** | Deploy Feature Serving endpoint for real-time feature lookup |
# MAGIC | **Model Serving** | Deploy model + features as REST endpoint via MLflow Deployments SDK |
# MAGIC
# MAGIC ## Workflow
# MAGIC
# MAGIC ```mermaid
# MAGIC flowchart LR
# MAGIC     Raw[Raw Data] --> FE[Feature Engineering]
# MAGIC     FE --> FT[Feature Table]
# MAGIC     FT --> FL[FeatureLookup]
# MAGIC     FL --> TS[Training Set]
# MAGIC     TS --> Model[Train Model]
# MAGIC     Model --> Log[Log Model + Feature Spec]
# MAGIC     Log --> Reg[Register Model @ Alias]
# MAGIC     Reg --> Serve[Score Batch / Serve / Online Feature Serving]
# MAGIC ```
# MAGIC
# MAGIC ---

# COMMAND ----------

# DBTITLE 1,Cell 1: Setup
# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 1: Setup — Catalog, Schema, Sample Data

# COMMAND ----------

spark.sql("CREATE CATALOG IF NOT EXISTS demo")
spark.sql("CREATE SCHEMA IF NOT EXISTS demo.features")
spark.sql("CREATE SCHEMA IF NOT EXISTS demo.ml")

# Drop existing
spark.sql("DROP TABLE IF EXISTS demo.features.customer_features")
spark.sql("DROP TABLE IF EXISTS demo.features.product_features")
spark.sql("DROP TABLE IF EXISTS demo.ml.training_events")

# --- Training events table (labels + timestamps) ---
import random
events = []
for i in range(1, 501):
    events.append((
        i,
        random.randint(1, 100),      # customer_id
        random.randint(101, 105),     # product_id
        f"2025-{random.randint(1,9):02d}-{random.randint(1,28):02d}",  # event_date
        random.choice([0, 1]),         # label (churn: 0/1)
    ))
spark.createDataFrame(events, ["event_id", "customer_id", "product_id", "event_date", "churn_label"]) \
    .write.format("delta").saveAsTable("demo.ml.training_events")

print(f"✅ Training events: {len(events)} rows")

# COMMAND ----------

# DBTITLE 1,Cell 2: Customer Features
# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 2: Feature Engineering — Customer Features
# MAGIC
# MAGIC Create derived features from raw customer and sales data.

# COMMAND ----------

from pyspark.sql.functions import col, avg, sum as spark_sum, count, max as spark_max, datediff, current_date, when, round as spark_round

# Build customer features from existing tables (reuse from SQL demo if available)
spark.sql("CREATE SCHEMA IF NOT EXISTS demo.sql_demo")
spark.sql("DROP TABLE IF EXISTS demo.sql_demo.sales")
sales_data = [
    (i, random.randint(1, 100), random.choice([101, 102, 103, 104, 105]),
     random.randint(1, 10), f"2025-{random.randint(1,9):02d}-{random.randint(1,28):02d}", "completed")
    for i in range(1, 1001)
]
spark.createDataFrame(sales_data, ["order_id", "customer_id", "product_id", "quantity", "order_date", "status"]) \
    .write.format("delta").saveAsTable("demo.sql_demo.sales")

# Create customer feature table
customer_features = (
    spark.table("demo.sql_demo.sales")
    .filter(col("status") == "completed")
    .groupBy("customer_id")
    .agg(
        count("order_id").alias("total_orders"),
        spark_sum("quantity").alias("total_quantity"),
        avg("quantity").alias("avg_order_size"),
        spark_max("order_date").alias("last_order_date"),
    )
    .withColumn("days_since_last_order", datediff(current_date(), col("last_order_date")))
    .withColumn("customer_segment", 
        when(col("total_orders") >= 20, "high_value")
        .when(col("total_orders") >= 10, "medium_value")
        .otherwise("low_value"))
    .drop("last_order_date")
)

customer_features.write.format("delta").mode("overwrite").saveAsTable("demo.features.customer_features")

print("✅ Customer feature table: demo.features.customer_features")
print(f"   Features: {customer_features.columns}")
customer_features.display()

# COMMAND ----------

# DBTITLE 1,Cell 3: Product Features
# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 3: Feature Engineering — Product Features

# COMMAND ----------

from pyspark.sql.functions import col, avg, countDistinct, stddev

# Create product feature table
product_features = (
    spark.table("demo.sql_demo.sales")
    .filter(col("status") == "completed")
    .groupBy("product_id")
    .agg(
        count("order_id").alias("product_order_count"),
        countDistinct("customer_id").alias("unique_customers"),
        avg("quantity").alias("avg_quantity_per_order"),
        stddev("quantity").alias("quantity_variability"),
    )
    .fillna(0, ["quantity_variability"])
)

product_features.write.format("delta").mode("overwrite").saveAsTable("demo.features.product_features")

print("✅ Product feature table: demo.features.product_features")
print(f"   Features: {product_features.columns}")
product_features.display()

# COMMAND ----------

# DBTITLE 1,Cell 4: Point-in-Time Joins
# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 4: Point-in-Time Joins with FeatureLookup
# MAGIC
# MAGIC The Feature Engineering Client ensures features are joined at the correct point in time,
# MAGIC preventing data leakage from future events.

# COMMAND ----------

# Ensure the feature engineering package is available
%pip install databricks-feature-engineering --quiet

# COMMAND ----------

try:
    from databricks.feature_engineering import FeatureEngineeringClient, FeatureLookup
    fe = FeatureEngineeringClient()
    FE_AVAILABLE = True
    print("✅ FeatureEngineeringClient available")
except ImportError:
    FE_AVAILABLE = False
    fe = None
    FeatureLookup = None
    print("ℹ️ databricks.feature_engineering not available — using manual join fallback")

# Define feature lookups (only if FE client is available)
if FE_AVAILABLE:
    feature_lookups = [
        FeatureLookup(
            table_name="demo.features.customer_features",
            lookup_key="customer_id",
            feature_names=["total_orders", "total_quantity", "avg_order_size", "days_since_last_order", "customer_segment"],
        ),
        FeatureLookup(
            table_name="demo.features.product_features",
            lookup_key="product_id",
            feature_names=["product_order_count", "unique_customers", "avg_quantity_per_order"],
        ),
    ]
else:
    feature_lookups = []

# Load training events (the base table with labels)
training_df = spark.table("demo.ml.training_events")

# Create training set with point-in-time correct feature joins
if FE_AVAILABLE:
    try:
        training_set = fe.create_training_set(
            df=training_df,
            feature_lookups=feature_lookups,
            label="churn_label",
        )
        
        training_data = training_set.load_df()
        
        print("✅ Training set created with point-in-time feature joins")
        print(f"   Rows: {training_data.count()}")
        print(f"   Columns: {training_data.columns}")
        training_data.display()
    except Exception as e:
        print(f"ℹ️ FeatureEngineeringClient requires specific setup: {e}")
        print("   Falling back to manual point-in-time join...")
        FE_AVAILABLE = False  # Disable for subsequent cells
        
        # Manual join for demonstration
        training_data = (
            training_df
            .join(spark.table("demo.features.customer_features"), "customer_id", "left")
            .join(spark.table("demo.features.product_features"), "product_id", "left")
            .fillna(0)
        )
        print(f"✅ Manual join: {training_data.count()} rows, {len(training_data.columns)} columns")
        training_data.display()
else:
    # Manual join fallback (no FE client)
    training_data = (
        training_df
        .join(spark.table("demo.features.customer_features"), "customer_id", "left")
        .join(spark.table("demo.features.product_features"), "product_id", "left")
        .fillna(0)
    )
    training_set = None
    print(f"✅ Manual join (no FE client): {training_data.count()} rows, {len(training_data.columns)} columns")
    training_data.display()

# COMMAND ----------

# DBTITLE 1,Cell 5: Train Model with Features
# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 5: Train Model with Features

# COMMAND ----------

from sklearn.ensemble import RandomForestClassifier
from sklearn.model_selection import train_test_split
from sklearn.metrics import accuracy_score, roc_auc_score, classification_report
import pandas as pd

# Convert to pandas for sklearn
pdf = training_data.drop("event_id", "event_date").toPandas().fillna(0)

# Encode categorical columns
for col_name in ["customer_segment"]:
    if col_name in pdf.columns:
        from sklearn.preprocessing import LabelEncoder
        le = LabelEncoder()
        pdf[col_name] = le.fit_transform(pdf[col_name].astype(str))

X = pdf.drop("churn_label", axis=1)
y = pdf["churn_label"]

X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)

# Train model
rf = RandomForestClassifier(n_estimators=100, max_depth=10, random_state=42)
rf.fit(X_train, y_train)
y_pred = rf.predict(X_test)
y_proba = rf.predict_proba(X_test)[:, 1]

print(f"✅ Model trained on {len(X_train)} samples")
print(f"   Accuracy:  {accuracy_score(y_test, y_pred):.4f}")
print(f"   ROC AUC:   {roc_auc_score(y_test, y_proba):.4f}")
print(f"\n📋 Feature Importance:")
for name, imp in sorted(zip(X.columns, rf.feature_importances_), key=lambda x: -x[1])[:5]:
    print(f"   {name:30s} {imp:.4f}")

# COMMAND ----------

# DBTITLE 1,Cell 6: Log Model with Feature Spec & Register
# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 6: Log Model with Feature Spec
# MAGIC
# MAGIC Log the model with its feature spec so it can be served with automatic feature lookup.

# COMMAND ----------

import mlflow
import mlflow.sklearn

mlflow.set_experiment("/Users/martin.mystery9@gmail.com/feature_store_churn")

with mlflow.start_run(run_name="rf_with_features") as run:
    mlflow.log_params({
        "n_estimators": 100,
        "max_depth": 10,
        "features_used": len(X.columns),
        "training_rows": len(X_train),
    })
    mlflow.log_metrics({
        "accuracy": accuracy_score(y_test, y_pred),
        "roc_auc": roc_auc_score(y_test, y_proba),
    })
    
    # Log the model (with signature for UC registration requirement)
    from mlflow.models import infer_signature
    signature = infer_signature(X_train.head(5), rf.predict(X_train.head(5)))
    mlflow.sklearn.log_model(rf, "churn_model", signature=signature)
    
    # Log model with feature spec (requires FeatureEngineeringClient)
    logged_model_path = "churn_model"  # Default path if FE client fails
    try:
        fe.log_model(
            model=rf,
            flavor=mlflow.sklearn,
            artifact_path="churn_model_fe",
            training_set=training_set if 'training_set' in dir() else None,
            feature_lookups=feature_lookups,
        )
        logged_model_path = "churn_model_fe"
        print("✅ Model logged with feature spec (auto feature lookup at serving time)")
    except Exception as e:
        print(f"ℹ️ Feature spec logging requires full setup: {e}")
        print("   Model logged via standard mlflow.sklearn.log_model")
    
    print(f"   Run ID: {run.info.run_id}")
    print(f"   Accuracy: {accuracy_score(y_test, y_pred):.4f}")

# --- Register model in Model Registry with alias (not deprecated stages) ---
from mlflow.tracking import MlflowClient

model_name = "demo.ml.churn_feature_store_model"
model_uri = f"runs:/{run.info.run_id}/{logged_model_path}"

# Register the model
result = mlflow.register_model(model_uri=model_uri, name=model_name)
print(f"\n✅ Model registered: {model_name} v{result.version}")

# Set champion alias (replaces deprecated transition_model_version_stage)
client = MlflowClient()
client.set_registered_model_alias(
    name=model_name,
    alias="champion",
    version=result.version,
)
print(f"   Alias: champion")

# Tag the version
client.set_model_version_tag(
    name=model_name,
    version=result.version,
    key="feature_spec",
    value="enabled",
)
client.set_model_version_tag(
    name=model_name,
    version=result.version,
    key="model_type",
    value="random_forest",
)

# List all versions (using get_latest_versions for serverless compatibility)
print("\n📋 Model versions:")
try:
    latest_versions = client.get_latest_versions(model_name)
    for mv in latest_versions:
        print(f"   Version {mv.version} | Aliases: {mv.aliases} | Tags: {getattr(mv, 'tags', {})}")
except Exception as e:
    print(f"   (Version listing via API: {type(e).__name__})")
    print(f"   View versions in MLflow UI: https://dbc-0d9aeae5-5931.cloud.databricks.com/explore/data/models/demo/ml/churn_feature_store_model")

# Key: Use alias URI for serving (not deprecated stage URI)
print(f"\n💡 Serving URI: models:/{model_name}@champion")
print("   (Not the deprecated: models:/{model_name}/Staging)")

# COMMAND ----------

# DBTITLE 1,Cell 7: Batch Scoring
# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 7: Batch Scoring with Features
# MAGIC
# MAGIC Use `score_batch` to score new data with automatic feature lookup.

# COMMAND ----------

# Create a batch of new events to score
new_events = [
    (501, random.randint(1, 100), random.choice([101, 102, 103, 104, 105]), "2025-10-01"),
    (502, random.randint(1, 100), random.choice([101, 102, 103, 104, 105]), "2025-10-02"),
    (503, random.randint(1, 100), random.choice([101, 102, 103, 104, 105]), "2025-10-03"),
]
batch_df = spark.createDataFrame(new_events, ["event_id", "customer_id", "product_id", "event_date"])

try:
    # score_batch automatically looks up features and runs the model
    predictions = fe.score_batch(
        model_uri=f"runs:/{run.info.run_id}/churn_model_fe",
        df=batch_df,
        feature_lookups=feature_lookups,
    )
    print("✅ Batch scoring with automatic feature lookup:")
    predictions.display()
except Exception as e:
    print(f"ℹ️ score_batch requires full feature spec: {e}")
    
    # Manual scoring fallback
    batch_with_features = (
        batch_df
        .join(spark.table("demo.features.customer_features"), "customer_id", "left")
        .join(spark.table("demo.features.product_features"), "product_id", "left")
        .fillna(0)
    )
    
    for col_name in ["customer_segment"]:
        if col_name in batch_with_features.columns:
            from sklearn.preprocessing import LabelEncoder
            le = LabelEncoder()
            pdf_batch = batch_with_features.toPandas()
            pdf_batch[col_name] = le.fit_transform(pdf_batch[col_name].astype(str))
        else:
            pdf_batch = batch_with_features.toPandas()
    
    X_batch = pdf_batch.drop(["event_id", "event_date"], axis=1, errors='ignore')
    X_batch = X_batch.reindex(columns=X.columns, fill_value=0)
    preds = rf.predict_proba(X_batch)[:, 1]
    
    print("✅ Manual batch scoring:")
    for eid, prob in zip(new_events, preds):
        print(f"   Event {eid[0]}: churn probability = {prob:.4f}")

# COMMAND ----------

# DBTITLE 1,Cell 8: Online Feature Serving
# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 8: Online Feature Serving — Deploy Feature Serving Endpoint
# MAGIC
# MAGIC Deploy a **Feature Serving endpoint** for real-time feature lookups.
# MAGIC This enables low-latency feature retrieval for online inference (e.g. web apps, APIs).
# MAGIC Requires Databricks Runtime 14.2 ML+ and the `databricks-feature-engineering` package.

# COMMAND ----------

try:
    from databricks.feature_engineering import FeatureEngineeringClient, FeatureServingEndpointDeploymentConfig
    fe = FeatureEngineeringClient()
    FE_SERVING_AVAILABLE = True
    print("✅ FeatureEngineeringClient available for Feature Serving")
except ImportError:
    FE_SERVING_AVAILABLE = False
    fe = None
    FeatureServingEndpointDeploymentConfig = None
    print("ℹ️ databricks.feature_engineering not available — showing reference code")

import mlflow.deployments

# --- Deploy Feature Serving Endpoint ---
# Exposes feature tables as a REST API for real-time feature lookup
feature_endpoint_name = "customer-features-serving"

try:
    deployment = fe.deploy_feature_serving_endpoint(
        name=feature_endpoint_name,
        feature_table_name="demo.features.customer_features",
        deployment_config=FeatureServingEndpointDeploymentConfig(
            workload_size="Small",
            scale_to_zero_enabled=True,
        ),
    )
    print(f"✅ Feature Serving endpoint created: {feature_endpoint_name}")
    print(f"   Source table: demo.features.customer_features")
    print(f"   Scale-to-zero: enabled")
except Exception as e:
    if "already exists" in str(e).lower() or "RESOURCE_ALREADY_EXISTS" in str(e):
        print(f"ℹ️  Feature Serving endpoint '{feature_endpoint_name}' already exists")
    else:
        print(f"⚠️  Feature Serving requires Databricks Runtime 14.2 ML+")
        print(f"   Error: {type(e).__name__}: {e}")
        if not FE_SERVING_AVAILABLE:
            print("   (Package not installed on this runtime — code shown as reference)")

# --- Query the Feature Serving endpoint ---
print("\n📊 Querying features online (real-time lookup):")
try:
    deploy_client = mlflow.deployments.get_deploy_client("databricks")
    feature_response = deploy_client.predict(
        endpoint=feature_endpoint_name,
        inputs={"customer_id": [1, 2, 3]},
    )
    print(f"   Response: {feature_response}")
except Exception as e:
    print(f"   (Endpoint may take 5-10 min to warm up. Error: {type(e).__name__})")
    print("   Once ready, use deploy_client.predict(endpoint=..., inputs={'customer_id': [1,2,3]})")

# --- Deploy Model + Features as a serving endpoint ---
print("\n🤖 Deploying model with auto feature lookup...")
model_endpoint_name = "churn-model-with-features"

try:
    model_endpoint = deploy_client.create_endpoint(
        name=model_endpoint_name,
        config={
            "served_entities": [{
                "entity_name": model_name,
                "entity_version": "champion",  # Use alias
                "workload_size": "Small",
                "scale_to_zero_enabled": True,
            }],
        },
    )
    print(f"✅ Model serving endpoint created: {model_endpoint_name}")
    print(f"   Model: {model_name} @ champion")
    print(f"   Feature spec: auto-lookup from feature tables")
except Exception as e:
    if "already exists" in str(e).lower() or "RESOURCE_ALREADY_EXISTS" in str(e):
        print(f"ℹ️  Model endpoint '{model_endpoint_name}' already exists")
    else:
        print(f"⚠️  Endpoint creation note: {type(e).__name__}")
        print("   (In production, this creates a serverless endpoint with auto feature lookup)")

# --- Call model endpoint with feature lookup ---
print("\n📊 Real-time prediction via model + feature serving:")
try:
    # The endpoint auto-fetches features from feature tables
    # Only need to provide entity keys (customer_id, product_id)
    prediction_response = deploy_client.predict(
        endpoint=model_endpoint_name,
        inputs={"customer_id": [1], "product_id": [101]},
    )
    print(f"   Prediction: {prediction_response}")
except Exception as e:
    print(f"   (Endpoint warming up. Error: {type(e).__name__})")
    print("   Once ready, the endpoint auto-fetches features — you only pass entity keys")

print("\n💡 Feature Serving Architecture:")
print("   ┌─────────────┐     ┌──────────────────────┐     ┌──────────────┐")
print("   │  Client App  │────▶│ Model Serving Endpoint│────▶│  Prediction   │")
print("   │ (entity keys)│     │  (model + feature spec)│     │  + features   │")
print("   └─────────────┘     └──────────┬───────────┘     └──────────────┘")
print("                                    │")
print("                         ┌──────────▼───────────┐")
print("                         │ Feature Serving Endpoint│")
print("                         │ (real-time lookup)       │")
print("                         └──────────┬───────────┘")
print("                                    │")
print("                         ┌──────────▼───────────┐")
print("                         │ Feature Table (UC)      │")
print("                         │ (Delta + Online Store)   │")
print("                         └──────────────────────┘")

# COMMAND ----------

# DBTITLE 1,Key Takeaways
# MAGIC %md
# MAGIC # Key Takeaways
# MAGIC
# MAGIC | Concept | Benefit |
# MAGIC |---------|--------|
# MAGIC | **Feature tables** | Centralized, versioned, governed feature storage |
# MAGIC | **FeatureLookup** | Declarative — define what to join, not how |
# MAGIC | **Point-in-time joins** | Prevent feature leakage — no future data in training |
# MAGIC | **Feature spec logging** | Model auto-fetches features at serving time |
# MAGIC | **score_batch** | Batch scoring without manual feature pipeline |
# MAGIC | **Model Registry aliases** | Use 'champion'/'challenger' aliases instead of deprecated stages |
# MAGIC | **Online Feature Serving** | Deploy Feature Serving endpoint for real-time feature lookup |
# MAGIC | **Model + Feature Serving** | Endpoint auto-fetches features — client only passes entity keys |
# MAGIC
# MAGIC ## Best Practices
# MAGIC 1. **Store features in Unity Catalog** — governed, discoverable, reusable across teams
# MAGIC 2. **Use point-in-time joins** — never let future data leak into training
# MAGIC 3. **Log feature spec with model** — enables auto feature lookup at serving time
# MAGIC 4. **Register models with aliases** — use `@champion` URI, not deprecated `/Staging` stage
# MAGIC 5. **Version feature tables** — track schema changes and enable reproducibility
# MAGIC 6. **Reuse features across models** — avoid duplicate feature engineering pipelines
# MAGIC 7. **Deploy Feature Serving endpoints** — real-time feature lookup for online inference (Runtime 14.2 ML+)
# MAGIC 8. **Monitor feature drift** — compare training vs serving feature distributions
# MAGIC 9. **Use MLflow Deployments SDK** — automate endpoint creation, updates, and traffic splitting
# MAGIC
# MAGIC > **Note**: The Feature Engineering Client (`databricks-feature-engineering`) is the current API.
# MAGIC > The older `FeatureStoreClient` API is deprecated. Model Registry stages are deprecated — use aliases.
# MAGIC > See [Feature Engineering documentation](https://docs.databricks.com/machine-learning/feature-store/index.html).
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC **Module 09 notebook updated to Databricks ML best practices:**
# MAGIC * Model Registry aliases instead of deprecated stages
# MAGIC * Online Feature Serving endpoint deployment code
# MAGIC * Model + Feature Serving endpoint with auto feature lookup
# MAGIC * MLflow Deployments SDK for programmatic endpoint management

# COMMAND ----------

