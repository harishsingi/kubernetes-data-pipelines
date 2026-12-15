# Manifests

Manifests are not hand-maintained here. Generate them from the plan:

```bash
python -m k8s_data_pipelines manifest --config config/pipelines.json > k8s/generated.yaml
```

Review the plan first (`plan` subcommand), then the generated YAML,
then apply it in a real cluster with `kubectl apply -f`. Applying is
deliberately a manual step; this repo never talks to a cluster.
