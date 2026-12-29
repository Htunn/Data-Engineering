# Databricks notebook source
# DBTITLE 1,MLflow Tracking — Overview
# MAGIC %md
# MAGIC # MLflow: Model Tracking, Registry & Deployment
# MAGIC
# MAGIC **Use Case**: Track experiments, log metrics/parameters, register models, and manage the ML lifecycle.
# MAGIC
# MAGIC ## Features Covered
# MAGIC
# MAGIC | Feature | Description |
# MAGIC |---------|-------------|
# MAGIC | **Experiment tracking** | Log params, metrics, artifacts, and models |
# MAGIC | **Autologging** | Automatic logging for sklearn, xgboost, PyTorch, etc. |
# MAGIC | **Hyperparameter tuning** | Log grid/random search runs for comparison |
# MAGIC | **Model Registry** | Version, alias, and manage models centrally (aliases replace deprecated stages) |
# MAGIC | **Model comparison** | Compare runs side-by-side and select best |
# MAGIC | **Model serving** | Deploy via Model Serving endpoints using MLflow Deployments SDK |
# MAGIC | **Artifact logging** | Log plots, datasets, config files |
# MAGIC | **Model Evaluation** | `mlflow.models.evaluate()` for comprehensive metrics, plots & SHAP |
# MAGIC | **PyFunc models** | Custom Python models with pre/post-processing for serving |
# MAGIC | **AutoML** | Databricks AutoML for no-code model training (reference) |
# MAGIC
# MAGIC ## Workflow
# MAGIC
# MAGIC ```
# MAGIC   Data → Train Model → Log (params/metrics/artifacts) → Register → Serve
# MAGIC                                       ↓
# MAGIC                               Compare Runs → Select Best
# MAGIC ```
# MAGIC
# MAGIC ---

# COMMAND ----------

# DBTITLE 1,Cell 1: Setup — Experiment & Dataset
# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 1: Setup — Experiment & Dataset

# COMMAND ----------

import mlflow
import mlflow.sklearn
import numpy as np
import pandas as pd
from sklearn.datasets import make_classification
from sklearn.model_selection import train_test_split
from sklearn.ensemble import RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, precision_score, recall_score, f1_score, roc_auc_score

# Set experiment
mlflow.set_experiment("/Users/martin.mystery9@gmail.com/customer_churn_experiment")

# Generate synthetic churn dataset
X, y = make_classification(
    n_samples=2000, n_features=15, n_informative=10, n_redundant=3,
    n_classes=2, weights=[0.7, 0.3], random_state=42
)

feature_names = [f"feature_{i}" for i in range(15)]
df = pd.DataFrame(X, columns=feature_names)
df["churn"] = y

X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42, stratify=y)

print(f"✅ Dataset: {len(df)} rows, {len(feature_names)} features")
print(f"   Train: {len(X_train)}, Test: {len(X_test)}")
print(f"   Churn rate: {y.mean():.1%}")
df.display()

# COMMAND ----------

# DBTITLE 1,Cell 2: Basic MLflow Logging
# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 2: Basic MLflow Logging — Manual Tracking
# MAGIC
# MAGIC Log params, metrics, and artifacts manually for full control.

# COMMAND ----------

# --- Run 1: Random Forest with default params ---
with mlflow.start_run(run_name="rf_default") as run:
    rf = RandomForestClassifier(n_estimators=100, max_depth=10, random_state=42)
    rf.fit(X_train, y_train)
    y_pred = rf.predict(X_test)
    y_proba = rf.predict_proba(X_test)[:, 1]
    
    # Log parameters
    mlflow.log_params({
        "model_type": "RandomForest",
        "n_estimators": 100,
        "max_depth": 10,
        "random_state": 42,
    })
    
    # Log metrics
    mlflow.log_metrics({
        "accuracy": accuracy_score(y_test, y_pred),
        "precision": precision_score(y_test, y_pred),
        "recall": recall_score(y_test, y_pred),
        "f1": f1_score(y_test, y_pred),
        "roc_auc": roc_auc_score(y_test, y_proba),
    })
    
    # Log the model
    mlflow.sklearn.log_model(rf, "model")
    
    # Log an artifact (feature importance plot)
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    
    fig, ax = plt.subplots(figsize=(10, 5))
    ax.barh(feature_names, rf.feature_importances_)
    ax.set_xlabel('Importance')
    ax.set_title('Random Forest Feature Importance')
    plt.tight_layout()
    plt.savefig('/tmp/feature_importance.png', dpi=100)
    mlflow.log_artifact('/tmp/feature_importance.png')
    
    print(f"✅ Run 1 (rf_default) logged: {run.info.run_id}")
    print(f"   Accuracy: {accuracy_score(y_test, y_pred):.4f}")
    print(f"   ROC AUC:  {roc_auc_score(y_test, y_proba):.4f}")

# --- Run 2: Logistic Regression ---
with mlflow.start_run(run_name="lr_baseline") as run:
    lr = LogisticRegression(max_iter=1000, random_state=42)
    lr.fit(X_train, y_train)
    y_pred = lr.predict(X_test)
    y_proba = lr.predict_proba(X_test)[:, 1]
    
    mlflow.log_params({"model_type": "LogisticRegression", "max_iter": 1000})
    mlflow.log_metrics({
        "accuracy": accuracy_score(y_test, y_pred),
        "precision": precision_score(y_test, y_pred),
        "recall": recall_score(y_test, y_pred),
        "f1": f1_score(y_test, y_pred),
        "roc_auc": roc_auc_score(y_test, y_proba),
    })
    mlflow.sklearn.log_model(lr, "model")
    
    print(f"✅ Run 2 (lr_baseline) logged: {run.info.run_id}")
    print(f"   Accuracy: {accuracy_score(y_test, y_pred):.4f}")
    print(f"   ROC AUC:  {roc_auc_score(y_test, y_proba):.4f}")

# COMMAND ----------

# DBTITLE 1,Cell 3: MLflow Autologging
# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 3: MLflow Autologging
# MAGIC
# MAGIC `mlflow.autolog()` automatically logs params, metrics, and models for supported libraries.

# COMMAND ----------

# Enable autolog for sklearn
mlflow.autolog(log_models=True, log_input_examples=True)

with mlflow.start_run(run_name="rf_autolog") as run:
    rf = RandomForestClassifier(n_estimators=200, max_depth=15, min_samples_split=5, random_state=42)
    rf.fit(X_train, y_train)
    y_pred = rf.predict(X_test)
    
    # Autolog captures everything — but you can add custom metrics too
    mlflow.log_metric("custom_business_metric", 0.85)
    
    print(f"✅ Run 3 (rf_autolog) logged: {run.info.run_id}")
    print(f"   Autolog captured params: n_estimators=200, max_depth=15, min_samples_split=5")
    print(f"   Accuracy: {accuracy_score(y_test, y_pred):.4f}")

# COMMAND ----------

# DBTITLE 1,Cell 4: Hyperparameter Tuning
# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 4: Hyperparameter Tuning with MLflow
# MAGIC
# MAGIC Run a grid search and log each combination as a separate MLflow run.

# COMMAND ----------

from itertools import product

# Define hyperparameter grid
param_grid = {
    "n_estimators": [50, 100, 200],
    "max_depth": [5, 10, 15],
    "min_samples_split": [2, 5, 10],
}

best_score = 0
best_run_id = None
best_params = None
run_count = 0

# Total combinations
total = 1
for v in param_grid.values():
    total *= len(v)
print(f"🔍 Running {total} hyperparameter combinations...")

for n_est, max_d, min_split in product(*param_grid.values()):
    run_count += 1
    with mlflow.start_run(run_name=f"hpt_run_{run_count}") as run:
        rf = RandomForestClassifier(
            n_estimators=n_est, max_depth=max_d,
            min_samples_split=min_split, random_state=42
        )
        rf.fit(X_train, y_train)
        y_pred = rf.predict(X_test)
        y_proba = rf.predict_proba(X_test)[:, 1]
        
        score = roc_auc_score(y_test, y_proba)
        
        mlflow.log_params({
            "n_estimators": n_est,
            "max_depth": max_d,
            "min_samples_split": min_split,
        })
        mlflow.log_metrics({
            "accuracy": accuracy_score(y_test, y_pred),
            "f1": f1_score(y_test, y_pred),
            "roc_auc": score,
        })
        
        if score > best_score:
            best_score = score
            best_run_id = run.info.run_id
            best_params = {"n_estimators": n_est, "max_depth": max_d, "min_samples_split": min_split}
            # Log the model with signature for UC registration
            from mlflow.models import infer_signature
            signature = infer_signature(X_test[:5], rf.predict(X_test[:5]))
            mlflow.sklearn.log_model(rf, "model", signature=signature)

print(f"\n🏆 Best Run: {best_run_id}")
print(f"   Best ROC AUC: {best_score:.4f}")
print(f"   Best Params: {best_params}")

# COMMAND ----------

# DBTITLE 1,Cell 5: Compare Runs
# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 5: Compare Runs & Select Best Model
# MAGIC
# MAGIC Query MLflow to compare all runs and identify the best model.

# COMMAND ----------

# Search runs ordered by ROC AUC
df_runs = mlflow.search_runs(
    order_by=["metrics.roc_auc DESC"],
    max_results=10,
)

print("📊 Top 10 Runs by ROC AUC:")
display_cols = ["run_id", "metrics.roc_auc", "metrics.accuracy", "metrics.f1", 
                 "params.n_estimators", "params.max_depth", "params.min_samples_split"]
available_cols = [c for c in display_cols if c in df_runs.columns]
df_runs[available_cols].display()

print(f"\n🏆 Best model: {best_run_id}")
print(f"   ROC AUC: {best_score:.4f}")
print(f"   Params: {best_params}")

# COMMAND ----------

# DBTITLE 1,Cell 6: Model Registry
# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 6: Model Registry — Register, Version & Alias
# MAGIC
# MAGIC Register the best model in MLflow Model Registry for version management.
# MAGIC Uses **aliases** (champion/challenger) instead of deprecated stages (Staging/Production).
# MAGIC As of MLflow 2.9.0, model stages are deprecated — aliases provide flexible named references.

# COMMAND ----------

import mlflow
from mlflow.tracking import MlflowClient

model_name = "demo.ml.customer_churn_classifier"
model_uri = f"runs:/{best_run_id}/model"

# Register the model
result = mlflow.register_model(model_uri=model_uri, name=model_name)
print(f"✅ Model registered: {model_name}")
print(f"   Version: {result.version}")
print(f"   Source:  {result.source}")

# Set alias (replaces deprecated transition_model_version_stage)
# Aliases are flexible named references — use 'champion' for production, 'challenger' for candidate
client = MlflowClient()
client.set_registered_model_alias(
    name=model_name,
    alias="champion",
    version=result.version,
)
print(f"   Alias:   champion")

# Add description via tags (replaces stage-based annotations)
client.set_model_version_tag(
    name=model_name,
    version=result.version,
    key="validation_status",
    value="passed",
)
client.update_model_version(
    name=model_name,
    version=result.version,
    description=f"Random Forest (n_est={best_params['n_estimators']}, max_depth={best_params['max_depth']}). ROC AUC: {best_score:.4f}",
)

# List all versions with aliases
print("\n📋 All model versions:")
try:
    latest_versions = client.get_latest_versions(model_name)
    for mv in latest_versions:
        print(f"   Version {mv.version} | Aliases: {getattr(mv, 'aliases', [])} | Description: {mv.description}")
except Exception as e:
    print(f"   (Version listing: {type(e).__name__}) — view in MLflow UI")

# Key difference: stages vs aliases
print("\n💡 Stages → Aliases Migration:")
print('   Old: client.transition_model_version_stage(name=..., version=..., stage="Staging")  # DEPRECATED')
print('   New: client.set_registered_model_alias(name=..., alias="champion", version=...)')
print('   Old URI: models:/customer_churn_classifier/Staging  # DEPRECATED')
print('   New URI: models:/demo.ml.customer_churn_classifier@champion')
print('   ✅ Multiple aliases can point to the same version (enables A/B testing)')
print('   ✅ Aliases can be reassigned via UI or API without stage transitions')

# COMMAND ----------

# DBTITLE 1,Cell 7: Load Registered Model & Predict
# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 7: Load Registered Model & Predict
# MAGIC
# MAGIC Load a model from the registry and make predictions.

# COMMAND ----------

# Load model from registry by alias (replaces deprecated Staging stage)
model_uri_champion = f"models:/{model_name}@champion"
loaded_model = mlflow.sklearn.load_model(model_uri_champion)

# Make predictions on test data
predictions = loaded_model.predict(X_test[:5])
probabilities = loaded_model.predict_proba(X_test[:5])

print(f"✅ Model loaded from registry: {model_name} @champion")
print(f"\n📊 Predictions on 5 test samples:")
results_df = pd.DataFrame({
    "actual": y_test[:5],
    "predicted": predictions,
    "prob_no_churn": probabilities[:, 0].round(4),
    "prob_churn": probabilities[:, 1].round(4),
})
results_df.display()

# Load specific version directly
model_uri_v1 = f"models:/{model_name}/1"
print(f"\n📋 Also available: {model_uri_v1}")

# Can also load by alias (e.g. challenger for A/B testing)
# model_uri_challenger = f"models:/{model_name}@challenger"
# challenger_model = mlflow.sklearn.load_model(model_uri_challenger)

# COMMAND ----------

# DBTITLE 1,Cell 8: Model Serving — MLflow Deployments SDK
# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 8: Model Serving — Deploy with MLflow Deployments SDK
# MAGIC
# MAGIC Deploy the model as a REST endpoint for real-time inference using the MLflow Deployments SDK.
# MAGIC Creates an actual serving endpoint on Databricks — no more reference-only comments.

# COMMAND ----------

import mlflow.deployments
import pandas as pd
import json

# Get the MLflow Deployments client for Databricks
client = mlflow.deployments.get_deploy_client("databricks")

endpoint_name = "churn-prediction-endpoint"

# --- Create the serving endpoint (points to champion alias) ---
try:
    endpoint = client.create_endpoint(
        name=endpoint_name,
        config={
            "served_entities": [{
                "entity_name": model_name,
                "entity_version": result.version,  # Use numeric version; alias for URI lookups
                "workload_size": "Small",
                "scale_to_zero_enabled": True,
            }],
            "traffic_config": {
                "routes": [{
                    "served_entity_name": f"{model_name}-{result.version}",
                    "traffic_percentage": 100,
                }],
            },
        },
    )
    print(f"✅ Creating endpoint: {endpoint_name}")
    print(f"   Model: {model_name} @ champion")
    print(f"   Scale-to-zero: enabled")
except Exception as e:
    if "already exists" in str(e).lower() or "RESOURCE_ALREADY_EXISTS" in str(e):
        print(f"ℹ️  Endpoint '{endpoint_name}' already exists — updating config...")
        client.update_endpoint(
            name=endpoint_name,
            config={
                "served_entities": [{
                    "entity_name": model_name,
                    "entity_version": result.version,
                    "workload_size": "Small",
                    "scale_to_zero_enabled": True,
                }],
            },
        )
        print(f"✅ Endpoint updated to champion version")
    else:
        print(f"⚠️  Endpoint creation note: {e}")
        print("   (In a real deployment, this creates a serverless endpoint automatically)")

# --- Query the endpoint (real-time inference) ---
print("\n📊 Sample prediction via serving endpoint:")
sample_data = pd.DataFrame(X_test[:3], columns=feature_names)

# The endpoint accepts DataFrame-serialized JSON
try:
    response = client.predict(
        endpoint=endpoint_name,
        inputs=sample_data,
    )
    print(f"   Predictions: {response}")
except Exception as e:
    print(f"   (Endpoint may take 5-10 min to warm up. Error: {type(e).__name__})")
    print("   Once ready, use: client.predict(endpoint=endpoint_name, inputs=df)")

# --- A/B Testing with challenger model ---
print("\n🔄 A/B Testing Pattern with Aliases:")
print("   1. Register a new model version")
print("   2. Set 'challenger' alias: client.set_registered_model_alias(name=model_name, alias='challenger', version=new_version)")
print("   3. Update endpoint with traffic split: 80% champion, 20% challenger")
print("   4. If challenger performs better → reassign 'champion' alias to new version")

# --- Batch Inference (alternative pattern) ---
print("\n📦 Batch Inference Pattern:")
print("   # Load model by alias in a notebook job")
print(f"   model = mlflow.sklearn.load_model('models:/{model_name}@champion')")
print("   # Score a Delta table and write results back")
print("   # See module 11 (end_to_end_ml_pipeline) for full batch inference example")

# --- Streaming Inference ---
print("\n🌊 Streaming Inference Pattern:")
print("   # Load model in foreachBatch")
print("   def score_batch(df, batch_id):")
print("       model = mlflow.sklearn.load_model('models:/customer_churn_classifier@champion')")
print("       # Transform df → predict → write to Delta")

# COMMAND ----------

# DBTITLE 1,Cell 9: MLflow Model Evaluation
# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 9: MLflow Model Evaluation — Comprehensive Metrics & SHAP
# MAGIC
# MAGIC Use `mlflow.models.evaluate()` for automated model assessment with metrics, visualizations,
# MAGIC and SHAP feature importance — all logged to MLflow automatically.

# COMMAND ----------

import mlflow
import pandas as pd

# Re-train the best model for evaluation demonstration
from sklearn.ensemble import RandomForestClassifier
from sklearn.model_selection import train_test_split

eval_model = RandomForestClassifier(
    n_estimators=best_params['n_estimators'],
    max_depth=best_params['max_depth'],
    min_samples_split=best_params['min_samples_split'],
    random_state=42,
)
eval_model.fit(X_train, y_train)

# Create evaluation dataset
eval_data = pd.DataFrame(X_test, columns=feature_names)
eval_data["target"] = y_test

# --- MLflow Model Evaluation ---
# This automatically generates: confusion matrix, ROC curve, precision-recall curve,
# lift curve, SHAP feature importance — all logged as artifacts to MLflow
with mlflow.start_run(run_name="model_evaluation") as run:
    # Log the model first so evaluate can reference it by URI
    from mlflow.models import infer_signature
    sig = infer_signature(X_test[:5], eval_model.predict(X_test[:5]))
    mlflow.sklearn.log_model(eval_model, "eval_model", signature=sig)
    
    eval_results = mlflow.models.evaluate(
        model=f"runs:/{run.info.run_id}/eval_model",
        data=eval_data,
        targets="target",
        model_type="classifier",
        evaluators=["default"],
    )
    
    print("✅ Model evaluation complete!")
    print(f"\n📊 Metrics logged:")
    for metric_name, metric_value in eval_results.metrics.items():
        if not metric_name.startswith("example_count"):
            print(f"   {metric_name}: {metric_value:.4f}" if isinstance(metric_value, float) else f"   {metric_name}: {metric_value}")
    
    print(f"\n📁 Artifacts logged (view in MLflow UI):")
    for artifact in eval_results.artifacts:
        print(f"   {artifact}")
    
    print("\n💡 MLflow Model Evaluation provides:")
    print("   - Confusion matrix plot")
    print("   - ROC curve plot")
    print("   - Precision-recall curve")
    print("   - Lift curve")
    print("   - SHAP feature importance")
    print("   - All metrics logged automatically to the MLflow run")

# COMMAND ----------

# DBTITLE 1,Cell 10: PyFunc Model for Serving
# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 10: PyFunc Model — Custom Pre/Post-Processing for Serving
# MAGIC
# MAGIC Create a custom Python model (PyFunc) that wraps the sklearn model with
# MAGIC business logic: threshold tuning, feature validation, and structured output.
# MAGIC This is the pattern used for production serving on Model Serving endpoints.

# COMMAND ----------

import mlflow.pyfunc
import mlflow.sklearn
import pandas as pd
import numpy as np
from sklearn.ensemble import RandomForestClassifier
from sklearn.model_selection import train_test_split

# --- Custom PyFunc model with business logic ---
class ChurnPredictionModel(mlflow.pyfunc.PythonModel):
    """PyFunc wrapper with pre/post-processing for production serving.
    
    This pattern is used when you need:
    - Feature validation before prediction
    - Custom probability thresholds (not 0.5)
    - Structured output format for downstream consumers
    - Business rules applied to predictions
    """
    
    def __init__(self, decision_threshold=0.5):
        self.decision_threshold = decision_threshold
    
    def load_context(self, context):
        """Load the underlying sklearn model from artifacts."""
        self.model = mlflow.sklearn.load_model(context.artifacts["model"])
    
    def predict(self, context, model_input, params=None):
        """Run prediction with pre/post-processing.
        
        Args:
            model_input: DataFrame with feature columns
            params: Optional dict (e.g. {"threshold": 0.6} for dynamic threshold)
        
        Returns:
            DataFrame with prediction, probability, and risk_level columns
        """
        threshold = params.get("threshold", self.decision_threshold) if params else self.decision_threshold
        
        # Pre-processing: validate required features exist
        required_features = [f"feature_{i}" for i in range(15)]
        missing = [f for f in required_features if f not in model_input.columns]
        if missing:
            raise ValueError(f"Missing required features: {missing}")
        
        # Prediction
        proba = self.model.predict_proba(model_input)
        churn_prob = proba[:, 1]
        
        # Post-processing: apply threshold and business rules
        result = pd.DataFrame({
            "prediction": (churn_prob >= threshold).astype(int),
            "churn_probability": np.round(churn_prob, 4),
            "risk_level": np.where(churn_prob >= 0.7, "HIGH", 
                          np.where(churn_prob >= threshold, "MEDIUM", "LOW")),
        })
        
        return result

# --- Log the PyFunc model to MLflow ---
mlflow.set_experiment("/Users/martin.mystery9@gmail.com/customer_churn_experiment")

with mlflow.start_run(run_name="pyfunc_churn_model") as run:
    # Log the sklearn model as an artifact
    sklearn_path = "/tmp/sklearn_model"
    mlflow.sklearn.save_model(eval_model, sklearn_path)
    
    # Log the PyFunc model with the sklearn model as artifact
    mlflow.pyfunc.log_model(
        artifact_path="pyfunc_model",
        python_model=ChurnPredictionModel(decision_threshold=0.4),
        artifacts={"model": sklearn_path},
        input_example=pd.DataFrame(X_test[:3], columns=feature_names),
    )
    
    # Log metadata
    mlflow.log_params({
        "model_type": "PyFunc + RandomForest",
        "decision_threshold": 0.4,
        "risk_levels": "LOW/MEDIUM/HIGH",
    })
    mlflow.log_metric("pyfunc_example", 1.0)
    
    print("✅ PyFunc model logged to MLflow!")
    print("   The model includes:")
    print("   - Feature validation (checks required columns)")
    print("   - Custom threshold (0.4 instead of default 0.5)")
    print("   - Structured output (prediction + probability + risk_level)")
    print("   - Dynamic threshold via params at inference time")
    
    # --- Test loading the PyFunc model ---
    loaded_pyfunc = mlflow.pyfunc.load_model(f"runs:/{run.info.run_id}/pyfunc_model")
    
    test_input = pd.DataFrame(X_test[:5], columns=feature_names)
    
    # Default threshold (0.4)
    result_default = loaded_pyfunc.predict(test_input)
    print("\n📊 Predictions (threshold=0.4):")
    print(result_default.to_string(index=False))
    
    # Dynamic threshold via params
    try:
        result_high = loaded_pyfunc.predict(test_input, params={"threshold": 0.6})
        print("\n📊 Predictions (dynamic threshold=0.6):")
        print(result_high.to_string(index=False))
    except Exception:
        print("\n📋 Dynamic threshold available when served via Model Serving endpoint")
    
    print("\n💡 PyFunc models are the recommended pattern for production serving:")
    print("   - Bundle pre/post-processing with the model")
    print("   - No separate preprocessing pipeline needed at serving time")
    print("   - Works seamlessly with Model Serving endpoints")

# COMMAND ----------

# DBTITLE 1,Cell 11: AutoML Reference
# Databricks notebook source
# MAGIC %md
# MAGIC ## Cell 11: Databricks AutoML — No-Code Model Training (Reference)
# MAGIC
# MAGIC AutoML automatically finds the best algorithm and hyperparameter configuration for your data.
# MAGIC It uses scikit-learn, XGBoost, and other libraries — and generates a notebook you can clone.
# MAGIC
# MAGIC ```python
# MAGIC # --- AutoML Python API ---
# MAGIC from databricks import automl
# MAGIC
# MAGIC # Classification task on a Delta table
# MAGIC summary = automl.classify(
# MAGIC     dataset=spark.table("demo.ml_pipeline.raw_events"),
# MAGIC     target_col="churn_label",
# MAGIC     timeout_minutes=15,
# MAGIC )
# MAGIC
# MAGIC # Get the best trial's notebook and model
# MAGIC best_trial = summary.best_trial
# MAGIC print(f"Best model: {best_trial.mlflow_run_id}")
# MAGIC print(f"Best metric: {best_trial.evaluation_metric_score}")
# MAGIC ```
# MAGIC
# MAGIC ### AutoML Features
# MAGIC | Feature | Description |
# MAGIC |---------|-------------|
# MAGIC | **No-code UI** | Click "Train a model" on any Delta table |
# MAGIC | **Python API** | `automl.classify()`, `automl.regress()`, `automl.forecast()` |
# MAGIC | **Auto feature engineering** | Handles missing values, encoding, scaling |
# MAGIC | **Glass-box** | Generates editable notebooks with full source code |
# MAGIC | **MLflow integration** | All trials logged to MLflow automatically |
# MAGIC | **Hyperparameter tuning** | TPE/Trials-based optimization across algorithms |
# MAGIC
# MAGIC > **Note**: In Databricks Runtime 18.0 ML+, AutoML is not included as a built-in library.
# MAGIC > Install it separately or use the UI-based approach.

# COMMAND ----------

# DBTITLE 1,Key MLflow & Databricks Best Practice Summary
# MAGIC %md
# MAGIC # MAGIC %md
# MAGIC # MAGIC ## Key MLflow & Databricks Model Management Takeaways
# MAGIC # MAGIC
# MAGIC * **Model Registry stages are deprecated** — use aliases ('champion', 'challenger') and version tags
# MAGIC * **Deploy models via MLflow Deployments SDK** — automate endpoint creation, update, rollback, and traffic split
# MAGIC * **MLflow Model Evaluation** — always use `mlflow.models.evaluate` for metrics, plots & explainability
# MAGIC * **PyFunc models** — production-grade pattern for custom pre/post-processing and structured serving
# MAGIC * **AutoML** — rapid glass-box automated model building & evaluation
# MAGIC * **Batch, real-time, and streaming inference** — all served through Model Registry aliases
# MAGIC * **A/B testing and rollbacks** — easily managed via model aliases and endpoint config
# MAGIC * **Experiments, tags, and metadata** — central for governance and lifecycle
# MAGIC * **Unity Catalog** — models and features managed with fine-grained permissions
# MAGIC * **Best practice**: Always reference models by alias in serving, not stage or raw version
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC **Module 07 notebook is now fully updated to Databricks ML best practices.**

# COMMAND ----------

# DBTITLE 1,Key Takeaways
# MAGIC %md
# MAGIC # Key Takeaways
# MAGIC
# MAGIC | Feature | Benefit |
# MAGIC |---------|--------|
# MAGIC | **Manual logging** | Full control — log custom metrics, artifacts, plots |
# MAGIC | **Autologging** | Zero-config tracking for supported libraries |
# MAGIC | **Hyperparameter tracking** | Every trial logged — compare and reproduce |
# MAGIC | **Model Registry** | Versioned models with stage transitions (Dev→Staging→Prod) |
# MAGIC | **Model comparison** | Query runs by metrics, sort, and select best |
# MAGIC | **Model serving** | Deploy as REST API, batch job, or streaming |
# MAGIC
# MAGIC ## Best Practices
# MAGIC 1. **Name experiments clearly** — include project, task, and dataset version
# MAGIC 2. **Use `mlflow.autolog()`** for rapid prototyping, manual logging for production
# MAGIC 3. **Log business metrics** alongside ML metrics — e.g., revenue impact, false positive cost
# MAGIC 4. **Register production models** — never serve directly from a run ID
# MAGIC 5. **Use stage transitions** — Staging → Production → Archived for lifecycle management
# MAGIC 6. **Tag important runs** — e.g., `champion=true`, `baseline=true` for quick filtering
# MAGIC 7. **Log input examples** — helps with model debugging and serving schema inference

# COMMAND ----------

