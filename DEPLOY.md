# Deploy: ad-event-aggregator

Flask HTTP API on port 8080. Self-contained — the included Kafka simulator
runs in-process and metrics persist to a local data directory. No external
databases, caches, or queues are required for the demo.

> Production note: the in-process Kafka simulator and local `MetricStore` are
> for dev/demo only. For production, replace them with a real broker
> (Kafka/Redpanda) and a managed store (ClickHouse, BigQuery, etc.). The k8s
> manifests in this repo do NOT spin up backing services — there are none to
> spin up.

## 1. Build & push the image

```sh
# Build locally
docker build -t ad-event-aggregator:dev .

# Tag & push to your registry (replace REGISTRY)
docker tag  ad-event-aggregator:dev REGISTRY/ad-event-aggregator:v0.1.0
docker push REGISTRY/ad-event-aggregator:v0.1.0
```

Then update `k8s/deployment.yaml` `image:` to `REGISTRY/ad-event-aggregator:v0.1.0`.

## 2. Apply manifests

```sh
kubectl apply -f k8s/configmap.yaml
kubectl apply -f k8s/deployment.yaml   # also creates the PVC
kubectl apply -f k8s/service.yaml
```

Or all at once:

```sh
kubectl apply -f k8s/
```

## 3. Verify

```sh
kubectl get pods -l app.kubernetes.io/name=ad-event-aggregator
kubectl rollout status deployment/ad-event-aggregator
kubectl logs -l app.kubernetes.io/name=ad-event-aggregator --tail=50
```

Health check (port-forward works on any cluster):

```sh
kubectl port-forward svc/ad-event-aggregator 8080:80
curl -fsS http://localhost:8080/v1/health
```

Once the `LoadBalancer` service has an external IP (EKS/GKE/AKS):

```sh
kubectl get svc ad-event-aggregator
curl -fsS http://<EXTERNAL-IP>/v1/health
```

## 4. Notable endpoints

- `POST /v1/events/clicks` — ingest a click event (JSON body)
- `POST /v1/events/impressions` — ingest an impression
- `GET  /v1/ads/{ad_id}/metrics?granularity=1h` — per-ad metrics
- `GET  /v1/ads/top?k=10&granularity=1h` — top-K ads
- `GET  /v1/metrics/pipeline` — pipeline observability

## 5. Tear down

```sh
kubectl delete -f k8s/
kubectl delete pvc ad-event-aggregator-data   # only if you want data gone
```

## Configuration

All env vars live in `k8s/configmap.yaml` (`PORT`, `GUNICORN_WORKERS`,
`GUNICORN_THREADS`, `DATA_DIR`). Edit and re-apply to change them.

## Scaling caveat

The app holds in-memory state (LRU caches, Kafka simulator, indexes). The
Deployment is pinned at `replicas: 1` with `strategy: Recreate`. Scaling
horizontally requires externalizing state first (see production note above).
