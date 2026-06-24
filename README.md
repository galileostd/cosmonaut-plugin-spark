# cosmonaut-plugin-spark

Cosmonaut plugin for [Apache Spark](https://spark.apache.org) via [Spark Operator](https://github.com/kubeflow/spark-operator).

Implements the [cosmonaut-sdk](https://github.com/galileostd/cosmonaut-sdk) `PluginService` gRPC interface.

## What it does

- **Health check** — verifies the Spark Operator CRD is available and reports running job count
- **Submit job** — creates a `SparkApplication` CRD; the Spark Operator manages pods
- **List jobs** — lists all `SparkApplication` objects in the configured namespace
- **Kill job** — deletes a `SparkApplication`, stopping the job
- **Get logs** — fetches logs from the Spark driver pod

## Architecture

The plugin talks directly to the Kubernetes API — not to a Spark HTTP endpoint. It creates and reads `SparkApplication` CRDs which the Spark Operator reconciles into driver and executor pods.

```
Cosmonaut control-plane
  → gRPC → cosmonaut-plugin-spark
    → K8s API → SparkApplication CRD
      → Spark Operator → driver pod + executor pods
```

## Deploy

```bash
helm install cosmonaut-plugin-spark ./charts/cosmonaut-plugin-spark \
  --namespace cosmonaut \
  --create-namespace
```

Register with the control-plane:

```yaml
apiVersion: cosmonaut.galileostd.io/v1
kind: CosmoComponent
metadata:
  name: spark
  namespace: cosmonaut
spec:
  plugin: spark
  type: processing
  endpoint: ""
  healthCheckIntervalSeconds: 60
  config:
    namespace: "spark-jobs"
    service_account: "spark"
```

## Submit a job

```bash
curl -X POST http://cosmonaut:8080/api/v1/components/cosmonaut/spark/exec \
  -H "Content-Type: application/json" \
  -d '{
    "action": "submit-job",
    "payload": {
      "name": "my-spark-job",
      "image": "apache/spark:3.5.0",
      "main_file": "local:///opt/spark/examples/jars/spark-examples_2.12-3.5.0.jar",
      "main_class": "org.apache.spark.examples.SparkPi",
      "type": "Scala"
    }
  }'
```

## License

Apache 2.0. Part of the [Cosmonaut](https://cosmonaut.galileostd.io) project.
