"""End-to-end verification of the whole risk pipeline against the running Docker stacks.

Run from the repo root:
  docker run --rm --network risk-net --network-alias verify \
    -v "$PWD":/work -w /work python:3.12-slim python tests/verify_pipeline.py
"""
import json
import time
import urllib.error
import urllib.request
import uuid
from datetime import date

MAIN = "http://coaching-platform-api-1:8080"
MODEL = "http://risk-model:8000"
NOTIFY = "http://notification-svc:8000"
REPORT = "http://report-svc:8000"
FEEDBACK = "http://feedback-svc:8000"
import os
ADMIN = (os.getenv("ADMIN_EMAIL", "admin@star.local"),
         os.getenv("ADMIN_PASSWORD", "Password123!"),
         os.getenv("ADMIN_SLUG", "star-coaching"))
API_KEY = os.getenv("PIPELINE_API_KEY", "")
HEADERS = {"X-Pipeline-Key": API_KEY} if API_KEY else {}

failures = 0


def check(name, ok, detail=""):
    global failures
    print(f"{'PASS' if ok else 'FAIL'} {name} {detail}")
    if not ok:
        failures += 1


def call(base, path, body=None, token=None, method=None, headers=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        base + path,
        data=data,
        method=method or ("POST" if data is not None else "GET"),
        headers={
            "Content-Type": "application/json",
            **({"Authorization": "Bearer " + token} if token else {}),
            **HEADERS,
            **(headers or {}),
        },
    )
    with urllib.request.urlopen(req, timeout=30) as response:
        raw = response.read().decode()
        return json.loads(raw) if raw else None


def status_of(base, path, body=None, method=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(base + path, data=data,
        method=method or ("POST" if data else "GET"),
        headers={"Content-Type": "application/json", **HEADERS})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code


def wait_for(name, predicate, timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            value = predicate()
            if value:
                return value
        except Exception:
            pass
        time.sleep(2)
    check(name, False, "timed out")
    return None


token = call(MAIN, "/api/auth/login",
             {"email": ADMIN[0], "password": ADMIN[1], "tenantSlug": ADMIN[2]})["accessToken"]
tenant = call(MAIN, "/api/auth/me", token=token)["tenantId"]
# Use a fresh student on every run so stale feature rows cannot make checks pass.
fresh_email = f"risk-verify-{uuid.uuid4().hex[:10]}@star.local"
student = call(MAIN, "/api/users/invite", {
    "email": fresh_email, "firstName": "Risk", "lastName": "Verify",
    "password": "Password123!", "roles": ["Student"],
}, token=token)["id"]
check("fresh student created", bool(student), student[:8])

# 1. attendance.recorded — mark one present and four absent sessions for the same student.
batches = call(MAIN, "/api/batches?pageSize=10", token=token)["items"]
batch = batches[0]
sessions = call(MAIN, f"/api/timetable?batchId={batch['id']}", token=token)
def ignore_conflict(fn, *args, **kwargs):
    try:
        return fn(*args, **kwargs)
    except urllib.error.HTTPError as exc:
        if exc.code in (400, 409):
            return None
        raise


ignore_conflict(call, MAIN, f"/api/batches/{batch['id']}/enrollments",
                {"studentId": student}, token=token)
marks = 0
present = 0
for index, session in enumerate(sessions[:5]):
    status = 1 if index == 0 else 2  # Present once, Absent four times
    response = ignore_conflict(call, MAIN, f"/api/sessions/{session['id']}/attendance",
                               {"records": [{"studentId": student, "status": status,
                                             "minutesLate": 0, "note": None}]}, token=token)
    if response:
        marks += 1
        present += 1 if status == 1 else 0
expected_pct = round(100.0 * present / marks, 2) if marks else 0
check("attendance events accepted", marks > 0, f"{marks} sessions, {present} present")

# 2. invoice.overdue — create an invoice whose due date is in the past, then detect it.
call(MAIN, "/api/invoices", {
    "studentId": student, "enrollmentId": None,
    "lines": [{"description": "Risk pipeline test fee", "quantity": 1,
               "unitPrice": 10000, "currency": "BDT"}],
    "discount": 0, "taxPercent": 0, "discountCode": None,
    "dueDate": (date.today() - __import__("datetime").timedelta(days=200)).isoformat(),
}, token=token)
overdue = call(MAIN, "/api/jobs/invoice-overdue", {}, token=token)
check("overdue detection accepted", bool(overdue.get("detected")), str(overdue)[:80])
call(MAIN, "/api/jobs/outbox/dispatch", {}, token=token)

# 3. result.published — push an exam result with a weak score through the webhook.
exam_id = str(uuid.uuid4())
result_response = call(MAIN, "/api/integrations/exam-results", {
    "tenantId": tenant, "examId": exam_id, "candidateIds": [student],
    "publishedCount": 1, "eventId": str(uuid.uuid4()),
    "scores": [{"candidateId": student, "score": 35}],
}, headers={"X-Integration-Key": "dev-integration-key"}, token=token)
check("result webhook accepted", result_response.get("notified") == 1, str(result_response)[:80])
call(MAIN, "/api/jobs/outbox/dispatch", {}, token=token)

# 4. feature rows must reflect all three event types.
def features_ready():
    value = call(REPORT, f"/features/{student}")
    if isinstance(value, dict) and value.get("attendance_pct", 0) > 0 \
            and value.get("fee_delinquency_days", 0) > 0 and value.get("avg_score", 0) > 0:
        return value
    return None


features = wait_for("features reflect attendance, fees and marks", features_ready, timeout=120)
if features:
    check("attendance percentage correct", features["attendance_pct"] == expected_pct,
          f"value={features['attendance_pct']} expected={expected_pct}")
    check("fee delinquency accrued", features["fee_delinquency_days"] > 100,
          f"days={features['fee_delinquency_days']}")
    check("average score recorded", features["avg_score"] == 35.0,
          f"score={features['avg_score']}")

# 5. risk model scored the student from those features.
scores = wait_for("risk score produced", lambda: [
    s for s in call(REPORT, "/risk/latest?limit=100", token=token) if s["student_id"] == student
])
if scores:
    latest = scores[0]
    check("high-risk student identified", latest["score"] >= 60,
          f"score={latest['score']} level={latest['level']}")
    check("risk factors explain the score", bool(latest["factors"]),
          f"factors={list(latest['factors'])}")

# 6. the digest consumer produced a teacher-facing monthly digest.
def find_digest():
    for summary in call(NOTIFY, "/digests"):
        detail = call(NOTIFY, f"/digests/{summary['id']}")
        if student in detail.get("student_ids", []):
            return detail
    return None


digests = wait_for("teacher digest built", find_digest)
if digests:
    check("digest contains the sliding student", True,
          f"count={len(digests['student_ids'])}")

# 7. reporting dashboards expose an aggregate.
summary = call(REPORT, "/risk/summary")
check("report summary has data", summary["total_scores"] > 0, str(summary["by_level"]))

# 8. feedback store accepts interventions/outcomes and feeds retraining.
intervention = call(FEEDBACK, "/interventions", {
    "tenant_id": tenant, "student_id": student, "teacher_id": None,
    "kind": "mentoring", "note": "Weekly check-in after risk alert",
})
check("intervention recorded", bool(intervention.get("id")))
outcome = call(FEEDBACK, "/outcomes", {
    "tenant_id": tenant, "student_id": student, "exam_id": exam_id,
    "passed": False, "dropped": False,
})
check("outcome recorded", bool(outcome.get("id")))
training = call(FEEDBACK, f"/training-data?limit=100&tenant_id={tenant}")
check("training data joins features and outcomes", any(
    row["student_id"] == student for row in training), f"rows={len(training)}")
retrained = call(MODEL, "/retrain", {}, method="POST")
check("model retrained with feedback", retrained["retrained"] and
      retrained["metadata"]["feedback_rows"] > 0,
      f"auc={retrained['metadata']['holdout_auc']} feedback={retrained['metadata']['feedback_rows']}")

# Negative checks: non-finite model inputs and negative pagination must be rejected.
status = status_of(MODEL, "/predict", {"attendance_pct": float("nan")})
check("NaN input rejected", status == 422, f"status={status}")
status = status_of(REPORT, "/risk/latest?limit=-5")
check("negative limit rejected", status == 422, f"status={status}")
status = status_of(FEEDBACK, "/outcomes", {"student_id": "probe"})
check("missing tenant rejected", status == 422, f"status={status}")

print("pipeline verification passed" if not failures else f"{failures} checks failed")
raise SystemExit(1 if failures else 0)
