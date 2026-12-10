"""CityFlow experiment runner: runs E1, E2 or the HPA burst inside the cluster and records the results.

  python run.py e1      2 processor pods, HPA off, one run per rate in E1_RATES (x RUNS)
  python run.py e2      E2_RATE events/s with 1, 2, 3 and 6 fixed processor pods (x RUNS)
  python run.py hpa     HPA on (1 to 6 pods, HPA_CPU % CPU), base rate, 3x burst, base rate again (x RUNS)
  python run.py calib   one short overload run with 1 and with 2 pods, to choose the E1/E2 rates
  python run.py e1 e2 hpa   several experiments one after the other

scripts/experiment.sh starts it as a Job in the processor image, which already has the Kafka and
Redis clients, with a ServiceAccount (k8s/60-experiment-rbac.yaml) that may scale the processor,
manage the HPA and start replayer Jobs. For every run it:

  1. stops replayer Jobs left from an earlier run, sets the processor pods (or the HPA), waits until
     every pod owns partitions, all partitions are owned once and the lag is 0, then empties Redis
     database 0 so every run starts from the same state;
  2. starts a replayer Job with the run's rate profile, split over several pods that start together;
  3. every 5 s records the topic's lag, produced and committed offsets, pods and CPU (SAMPLE);
  4. after the replayer ends, waits until the lag is 0 again (or stops falling), then reads every
     event's wait time and the processors' 10-second stats from Redis.

Everything is printed as one JSON object per line (SAMPLE, STAT, SEGMENT, RESULT). Runs that finished
cleanly are kept in Redis database 1 and skipped next time, so a stopped experiment can be resumed.
"""
import json
import os
import re
import socket
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

import redis
from confluent_kafka import Consumer, KafkaException, TopicPartition

import expcore

NS = os.environ.get("NAMESPACE", "cityflow")
TOPIC = os.environ.get("TOPIC", "trips")
GROUP = os.environ.get("GROUP", "zone-processor-v2")
REPLAYER_IMAGE = os.environ.get("REPLAYER_IMAGE", "ord.ocir.io/axfjmzzptl5d/4218-team5/replayer:v2")
SAMPLE_EVERY_S = 5
SETTLE_TIMEOUT_S = 600      # pods ready, partitions assigned, lag 0
STALL_S = 120               # stop waiting for the drain when nothing was committed for this long
DRAIN_CAP_S = 1800
SA = "/var/run/secrets/kubernetes.io/serviceaccount"


def log(msg):
    print("[runner] %s" % msg, flush=True)


def emit(kind, obj):
    line = "%s %s" % (kind, json.dumps(obj, separators=(",", ":")))
    print(line, flush=True)
    return line


def retry(what, fn, attempts=4):
    """fn() with retries 1, 2, 4 s apart: one dropped request must not end a two-hour experiment."""
    for i in range(attempts):
        try:
            return fn()
        except (OSError, KafkaException, RetryableHTTP) as e:  # OSError covers URLError and timeouts
            if i == attempts - 1:
                raise
            log("%s failed (%s), retrying" % (what, str(e)[:200]))
            time.sleep(2 ** i)


class RetryableHTTP(Exception):
    pass


class Kube:
    """The few Kubernetes API calls the runner needs, over HTTPS with the pod's ServiceAccount."""

    def __init__(self):
        self.base = "https://%s:%s" % (os.environ["KUBERNETES_SERVICE_HOST"], os.environ["KUBERNETES_SERVICE_PORT"])
        self.ctx = ssl.create_default_context(cafile=SA + "/ca.crt")

    def call(self, method, path, body=None, ctype="application/json", missing_ok=False, text=False):
        return retry("%s %s" % (method, path), lambda: self._call(method, path, body, ctype, missing_ok, text))

    def _call(self, method, path, body, ctype, missing_ok, text):
        with open(SA + "/token") as f:  # re-read: the kubelet rotates the token
            token = f.read().strip()
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.base + path, data=data, method=method, headers={
            "Authorization": "Bearer " + token, "Content-Type": ctype,
            "Accept": "*/*" if text else "application/json"})
        try:
            with urllib.request.urlopen(req, context=self.ctx, timeout=30) as resp:
                raw = resp.read().decode()
        except urllib.error.HTTPError as e:
            if e.code == 404 and missing_ok:
                return None
            msg = "%s %s -> HTTP %d: %s" % (method, path, e.code, e.read().decode()[:300])
            if e.code == 429 or e.code >= 500:
                raise RetryableHTTP(msg)
            raise RuntimeError(msg)
        return raw if text else (json.loads(raw) if raw else {})

    # processor Deployment and HPA
    def scale(self, replicas):
        self.call("PATCH", "/apis/apps/v1/namespaces/%s/deployments/processor/scale" % NS,
                  {"spec": {"replicas": replicas}}, ctype="application/merge-patch+json")

    def deployment(self):
        return self.call("GET", "/apis/apps/v1/namespaces/%s/deployments/processor" % NS)

    def hpa(self):
        return self.call("GET", "/apis/autoscaling/v2/namespaces/%s/horizontalpodautoscalers/processor" % NS,
                         missing_ok=True)

    def delete_hpa(self):
        self.call("DELETE", "/apis/autoscaling/v2/namespaces/%s/horizontalpodautoscalers/processor" % NS,
                  missing_ok=True)

    def create_hpa(self, cpu_pct):
        # Same as k8s/50-hpa.yaml.
        self.call("POST", "/apis/autoscaling/v2/namespaces/%s/horizontalpodautoscalers" % NS, {
            "apiVersion": "autoscaling/v2", "kind": "HorizontalPodAutoscaler",
            "metadata": {"name": "processor", "namespace": NS},
            "spec": {
                "scaleTargetRef": {"apiVersion": "apps/v1", "kind": "Deployment", "name": "processor"},
                "minReplicas": 1, "maxReplicas": 6,
                "metrics": [{"type": "Resource", "resource": {
                    "name": "cpu", "target": {"type": "Utilization", "averageUtilization": cpu_pct}}}],
            }})

    # pods, logs, metrics
    def pods(self, selector):
        q = urllib.parse.urlencode({"labelSelector": selector})
        return self.call("GET", "/api/v1/namespaces/%s/pods?%s" % (NS, q))["items"]

    def pod(self, name):
        return self.call("GET", "/api/v1/namespaces/%s/pods/%s" % (NS, name))

    def logs(self, pod):
        return self.call("GET", "/api/v1/namespaces/%s/pods/%s/log" % (NS, pod), text=True, missing_ok=True) or ""

    def pod_cpu(self):
        """Processor pod name -> CPU in millicores, from metrics-server ({} if not available)."""
        q = urllib.parse.urlencode({"labelSelector": "app=processor"})
        try:
            items = self.call("GET", "/apis/metrics.k8s.io/v1beta1/namespaces/%s/pods?%s" % (NS, q))["items"]
        except (RuntimeError, OSError, RetryableHTTP):
            return {}
        return {i["metadata"]["name"]: round(sum(expcore.cpu_millicores(c["usage"]["cpu"]) for c in i["containers"]), 1)
                for i in items}

    # replayer Jobs
    def create_replayer(self, name, run, parts, profile, start_at_ms, owner):
        env = [{"name": "PROFILE", "value": expcore.profile_spec(profile)},
               {"name": "RUN_ID", "value": run},
               {"name": "PARTS", "value": str(parts)},
               {"name": "OFFSET", "value": "0"},
               {"name": "START_AT_MS", "value": str(start_at_ms)},
               {"name": "KAFKA_PASS", "valueFrom": {"secretKeyRef": {"name": "kafka-auth", "key": "KAFKA_PASS"}}}]
        # Same pod as k8s/41-job-replay.yaml, as an Indexed Job with `parts` pods. Owned by the runner pod,
        # so deleting the runner also stops its replayers.
        self.call("POST", "/apis/batch/v1/namespaces/%s/jobs" % NS, {
            "apiVersion": "batch/v1", "kind": "Job",
            "metadata": {"name": name, "namespace": NS, "labels": {"app": "exp-replayer"},
                         "ownerReferences": [{"apiVersion": "v1", "kind": "Pod", "name": owner["metadata"]["name"],
                                              "uid": owner["metadata"]["uid"]}]},
            "spec": {
                "completions": parts, "parallelism": parts, "completionMode": "Indexed",
                "backoffLimit": 0, "ttlSecondsAfterFinished": 3600,
                "template": {"metadata": {"labels": {"app": "exp-replayer"}}, "spec": {
                    "restartPolicy": "Never",
                    "imagePullSecrets": [{"name": "ocir-secret"}],
                    "containers": [{
                        "name": "replayer", "image": REPLAYER_IMAGE, "imagePullPolicy": "Always",
                        "args": ["replay"],
                        "envFrom": [{"configMapRef": {"name": "cityflow-config"}}],
                        "env": env,
                        "resources": {"requests": {"cpu": "250m", "memory": "512Mi"},
                                      "limits": {"cpu": "1", "memory": "1Gi"}},
                        "volumeMounts": [{"name": "oci-api", "mountPath": "/etc/oci", "readOnly": True}],
                    }],
                    "volumes": [{"name": "oci-api", "secret": {"secretName": "oci-api"}}],
                }},
            }})

    def job(self, name):
        return self.call("GET", "/apis/batch/v1/namespaces/%s/jobs/%s" % (NS, name), missing_ok=True)

    def replayer_jobs(self):
        q = urllib.parse.urlencode({"labelSelector": "app=exp-replayer"})
        return [j["metadata"]["name"] for j in self.call("GET", "/apis/batch/v1/namespaces/%s/jobs?%s" % (NS, q))["items"]]

    def delete_job(self, name):
        self.call("DELETE", "/apis/batch/v1/namespaces/%s/jobs/%s" % (NS, name),
                  {"propagationPolicy": "Background"}, missing_ok=True)


class Lag:
    """Reads the topic's offsets and the consumer group's committed offsets, without joining the group."""

    def __init__(self):
        conf = {
            "bootstrap.servers": os.environ["BOOTSTRAP"],
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "PLAIN",
            "sasl.username": os.environ["KAFKA_USER"],
            "sasl.password": os.environ["KAFKA_PASS"],
            "group.id": GROUP,             # only used to look up the group's committed offsets
            "enable.auto.commit": False,
            "client.id": "exp-runner-" + socket.gethostname(),
        }
        for ca in ("/etc/ssl/certs/ca-certificates.crt", "/etc/pki/tls/certs/ca-bundle.crt"):
            if os.path.exists(ca):
                conf["ssl.ca.location"] = ca
                break
        self.consumer = Consumer(conf)
        meta = retry("list_topics", lambda: self.consumer.list_topics(TOPIC, timeout=30))
        topic = meta.topics.get(TOPIC)
        if topic is None or topic.error is not None or not topic.partitions:
            raise SystemExit("topic %s not found or has no partitions: %s" % (TOPIC, topic and topic.error))
        self.partitions = sorted(topic.partitions)

    def read(self):
        """(high, committed, low): partition -> offset, from one round of requests."""
        return retry("Kafka offsets", self._read)

    def _read(self):
        tps = [TopicPartition(TOPIC, p) for p in self.partitions]
        committed = {}
        for tp in self.consumer.committed(tps, timeout=20):
            if tp.error is not None:
                raise KafkaException(tp.error)
            committed[tp.partition] = tp.offset
        high, low = {}, {}
        for p in self.partitions:
            low[p], high[p] = self.consumer.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=20, cached=False)
        return high, committed, low


class Runner:
    def __init__(self, cfg):
        self.cfg = cfg
        self.kube = Kube()
        self.me = self.kube.pod(os.environ["HOSTNAME"])
        self.lag = Lag()
        host = os.environ.get("REDIS_HOST", "redis")
        self.data = redis.Redis(host=host, port=6379, db=0, decode_responses=True)   # the app's database
        self.book = redis.Redis(host=host, port=6379, db=1, decode_responses=True)   # the runner's results
        self.samples = []

    # -- helpers --------------------------------------------------------------------------------
    def sample(self, run, phase):
        """One SAMPLE; None (and a log line) if Kafka or the API stayed unreachable through the retries."""
        try:
            high, committed, low = self.lag.read()
            dep = self.kube.deployment()["status"]
            cpu = self.kube.pod_cpu()
            hpa = self.kube.hpa()
        except Exception as e:  # noqa: BLE001 - skip this sample, keep the experiment going
            log("%s: sample skipped: %s" % (run, str(e)[:200]))
            return None
        lag = expcore.partition_lag(high, committed, low)
        s = {"run": run, "phase": phase, "t": int(time.time() * 1000),
             "lag": sum(lag.values()), "lag_p": [lag[p] for p in self.lag.partitions],
             "high": sum(high.values()), "high_p": [high[p] for p in self.lag.partitions],
             "committed": sum(max(committed.get(p, 0), 0) for p in self.lag.partitions),
             "pods": dep.get("replicas", 0), "ready": dep.get("readyReplicas", 0), "cpu_m": cpu}
        if hpa:
            st = hpa.get("status", {})
            s["hpa_desired"] = st.get("desiredReplicas")
            cur = [m for m in st.get("currentMetrics") or [] if m.get("type") == "Resource"]
            s["hpa_cpu_pct"] = cur[0]["resource"]["current"].get("averageUtilization") if cur else None
        self.samples.append(s)
        return s

    def owned_partitions(self):
        """Processor pod -> partitions it owns, from the owner:<pod> keys the processors refresh every 10 s."""
        out = {}
        for key in self.data.scan_iter("owner:*"):
            value = self.data.get(key)
            if value is not None:
                out[key.split(":", 1)[1]] = set(json.loads(value))
        return out

    def stop_replayers(self):
        """Delete replayer Jobs left from an earlier or interrupted run and wait until their pods are gone."""
        for name in self.kube.replayer_jobs():
            log("deleting leftover replayer Job %s" % name)
            self.kube.delete_job(name)
        while self.kube.pods("app=exp-replayer"):
            time.sleep(3)

    def settle(self, run, spec):
        """Wait until the pods are ready, share all partitions (each owned once, every pod owning some)
        and the lag is 0, two samples in a row. With spec["hpa"], create the HPA afterwards."""
        pods = spec["pods"]
        self.kube.delete_hpa()
        deadline = time.time() + SETTLE_TIMEOUT_S
        good = 0
        while time.time() < deadline:
            self.kube.scale(pods)  # again each time, in case the HPA changed it just before it was deleted
            dep = self.kube.deployment()["status"]
            owned = self.owned_partitions()
            s = self.sample(run, "settle")
            ok = (s is not None and dep.get("replicas") == pods and dep.get("readyReplicas") == pods
                  and expcore.group_settled(owned, len(self.lag.partitions), pods) and s["lag"] == 0)
            good = good + 1 if ok else 0
            if good >= 2:
                log("%s: %d pods own %s, lag 0" % (run, pods, {k[-5:]: sorted(v) for k, v in owned.items()}))
                if spec["hpa"]:
                    self.kube.create_hpa(int(self.cfg["HPA_CPU"]))
                    log("%s: HPA created (1 to 6 pods, %s%% CPU)" % (run, self.cfg["HPA_CPU"]))
                return True
            time.sleep(SAMPLE_EVERY_S)
        log("%s: not settled after %ds (pods %s/%s, lag %s, owned %s)"
            % (run, SETTLE_TIMEOUT_S, dep.get("readyReplicas"), pods, s and s["lag"],
               {k[-5:]: sorted(v) for k, v in owned.items()}))
        return False

    def wait_times(self, run):
        """Every new event's wait time recorded during the run, sorted. Renamed first, so a processor
        still writing cannot shift the list while it is read."""
        snap = "wait_ms:" + run
        try:
            self.data.rename("wait_ms", snap)
        except redis.ResponseError:  # no such key: no events were counted
            return []
        values = []
        n = self.data.llen(snap)
        for start in range(0, n, 200000):
            values.extend(int(v) for v in self.data.lrange(snap, start, start + 199999))
        self.data.delete(snap)
        values.sort()
        return values

    # -- one run --------------------------------------------------------------------------------
    def run(self, spec):
        run = spec["run"]
        self.samples = []
        self.stop_replayers()
        if not self.settle(run, spec):
            result = {"run": run, "experiment": spec["experiment"], "status": "not settled"}
            emit("RESULT", result)
            return result
        self.data.flushdb()
        peak = max(rate for _secs, rate in spec["profile"])
        parts = expcore.replayer_parts(peak, float(self.cfg["REPLAYER_MAX"]))
        job = "exp-" + run
        t_start = int(time.time() * 1000)
        delay_s = float(self.cfg["START_DELAY_S"])
        start_at = t_start + int(delay_s * 1000)
        self.kube.create_replayer(job, run, parts, expcore.split_profile(spec["profile"], parts), start_at, self.me)
        log("%s: replayer Job %s, %d pod(s), profile %s, sending from %d"
            % (run, job, parts, expcore.profile_spec(spec["profile"]), start_at))

        send_s = sum(secs for secs, _rate in spec["profile"])
        hard_end = time.time() + delay_s + send_s + 600 + spec["tail_s"] + DRAIN_CAP_S
        t_sent = None
        status = "ok"
        last_progress = (0, time.time())  # (committed, when it last grew)
        while True:
            if time.time() > hard_end:
                status = "timed out"
                break
            s = self.sample(run, "run")
            j = (self.kube.job(job) or {}).get("status", {})
            if t_sent is None and (j.get("succeeded", 0) >= parts or j.get("failed", 0) > 0):
                t_sent = int(time.time() * 1000)
                if j.get("failed", 0) > 0:
                    status = "replayer failed"
                log("%s: replayer finished (%s), lag %s" % (run, status, s and s["lag"]))
            if s is not None and s["committed"] > last_progress[0]:
                last_progress = (s["committed"], time.time())
            if t_sent is not None and s is not None:
                after = (s["t"] - t_sent) / 1000.0
                if after >= spec["tail_s"]:
                    if s["lag"] == 0:
                        break
                    if time.time() - last_progress[1] > STALL_S:
                        status = "lag stopped falling at %d" % s["lag"]
                        break
            time.sleep(SAMPLE_EVERY_S)
        t_end = int(time.time() * 1000)
        time.sleep(12)  # the processors write their last 10-second stats

        lines = []
        segments = []
        acked = 0
        for pod in self.kube.pods("job-name=" + job):
            text = self.kube.logs(pod["metadata"]["name"])
            for m in re.finditer(r"SEGMENT (\{.*\})", text):
                seg = json.loads(m.group(1))
                segments.append(seg)
                lines.append(emit("SEGMENT", seg))
            acked += sum(int(a) for a, _b in re.findall(r"produced (\d+)/(\d+) events", text))
            for warn in re.findall(r"WARNING .*", text):
                log("%s: replayer %s" % (run, warn))
        stats = [json.loads(x) for x in self.data.lrange("stats", 0, -1)]
        for st in stats:
            lines.append(emit("STAT", dict(st, run=run)))
        for s in self.samples:
            lines.append(emit("SAMPLE", s))

        waits = self.wait_times(run)
        running = [s for s in self.samples if s["phase"] == "run"]
        result = {
            "run": run, "experiment": spec["experiment"], "round": spec["round"], "pods": spec["pods"],
            "hpa": spec["hpa"], "rate": spec["rate"], "profile": spec["profile"], "replayer_pods": parts,
            "status": status, "t_start": t_start, "start_at": start_at, "t_sent": t_sent, "t_end": t_end,
            "send_start": min((x["start_ms"] for x in segments), default=None),
            "send_end": max((x["end_ms"] for x in segments), default=None),
            "segments_seen": len(segments), "segments_expected": parts * len(spec["profile"]),
            "sent": sum(seg["sent"] for seg in segments), "acked": acked,
            "events_recorded": len(waits),
            "duplicates": sum(st.get("duplicates", 0) for st in stats),
            "wait_p50_ms": expcore.percentile(waits, 50), "wait_p95_ms": expcore.percentile(waits, 95),
            "wait_p99_ms": expcore.percentile(waits, 99), "wait_max_ms": waits[-1] if waits else None,
            "max_lag": max((s["lag"] for s in running), default=None),
            "max_ready": max((s["ready"] for s in running), default=None),
        }
        lines.append(emit("RESULT", result))
        pipe = self.book.pipeline()
        pipe.delete("exp:lines:" + run)
        pipe.rpush("exp:lines:" + run, *lines)
        if status == "ok":
            pipe.hset("exp:results", run, json.dumps(result))  # only clean runs count as done
        pipe.execute()
        self.kube.delete_job(job)
        return result


def main():
    experiments = sys.argv[1:] or [""]
    cfg = {k: os.environ.get(k, v) for k, v in expcore.DEFAULTS.items()}
    runs = [spec for experiment in experiments for spec in expcore.plan(experiment, cfg)]
    runner = Runner(cfg)
    log("experiments %s: %d runs, partitions %s, group %s, settings %s"
        % (" ".join(experiments), len(runs), runner.lag.partitions, GROUP, json.dumps(cfg, sort_keys=True)))
    redo = set(os.environ.get("REDO", "").split(","))
    for spec in runs:
        if runner.book.hexists("exp:results", spec["run"]) and spec["run"] not in redo:
            log("%s: already done, printing the saved lines" % spec["run"])
            for line in runner.book.lrange("exp:lines:" + spec["run"], 0, -1):
                print(line, flush=True)
            continue
        log("=== %s ===" % spec["run"])
        runner.run(spec)
    # Leave the cluster as the manifests describe it: 2 processor pods and no HPA.
    runner.stop_replayers()
    runner.kube.delete_hpa()
    runner.kube.scale(2)
    log("experiments %s done" % " ".join(experiments))


if __name__ == "__main__":
    main()
