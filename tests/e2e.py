"""Black-box checks through Gateway. --faults also controls the local Compose stack."""
import argparse
import json
import os
import subprocess
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from urllib.error import HTTPError
from urllib.request import Request, urlopen

BASE = "http://127.0.0.1:" + os.getenv("PORT", "8080")
USER = "test-" + uuid.uuid4().hex


def api(method, path, status=200, data=None, user=USER):
    headers = {"Content-Type": "application/json"}
    if user:
        headers["X-User-ID"] = user
    body = json.dumps(data).encode() if data is not None else None
    request = Request(BASE + path, data=body, headers=headers, method=method)
    try:
        response = urlopen(request, timeout=10)
    except HTTPError as exc:
        response = exc
    with response:
        raw = response.read()
        assert response.status == status, (method, path, response.status, raw)
        return json.loads(raw)


def balance(user=USER):
    return api("GET", "/accounts/balance", user=user)["balance"]


def credit(amount, user=USER):
    return api("POST", "/accounts/top-up", 200, {"amount": amount}, user)["balance"]


def order(amount, user=USER):
    row = api("POST", "/orders", 202, {"amount": amount, "description": "Планер ВШЭ"}, user)
    assert row["status"] == "NEW" and row["user_id"] == user
    return row["id"]


def settled(oid, user=USER):
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        row = api("GET", "/orders/" + oid, user=user)
        if row["status"] != "NEW":
            return row
        time.sleep(0.15)
    raise TimeoutError(oid)


def scenarios():
    api("GET", "/orders", 400, user=None)
    api("GET", "/accounts/balance", 404)
    api("POST", "/accounts/top-up", 404, {"amount": 1})
    missing = order(10)
    assert settled(missing)["reason"] == "account_missing"
    api("POST", "/accounts", 201)
    api("POST", "/accounts", 409)
    for invalid in [0, -1, 0.1, 10**12 + 1, "100"]:
        api("POST", "/accounts/top-up", 400, {"amount": invalid})
        api("POST", "/orders", 400, {"amount": invalid, "description": "x"})
    api("POST", "/orders", 400, {"amount": 1, "description": "  "})
    assert credit(10000) == 10000
    paid = order(3500)
    assert settled(paid)["status"] == "FINISHED"
    refused = order(6501)
    result = settled(refused)
    assert result["status"] == "CANCELLED" and result["reason"] == "insufficient_funds"
    assert balance() == 6500
    assert {row["id"] for row in api("GET", "/orders")} == {paid, refused, missing}
    assert api("GET", "/orders", user=USER+"x") == []
    api("GET", "/orders/"+paid, 404, user=USER+"x")
    print("OK  Six endpoints, validation, user isolation and both cancellation reasons")
    return [missing, paid, refused]


def concurrent():
    user = USER + "-parallel"
    api("POST", "/accounts", 201, user=user)
    credit(5000, user)
    with ThreadPoolExecutor(max_workers=12) as pool:
        futures = []
        for _ in range(40):
            futures.append(pool.submit(order, 200, user))
            futures.append(pool.submit(credit, 100, user))
        for future in futures:
            future.result()
    rows = api("GET", "/orders", user=user)
    assert len(rows) == 40
    for row in rows:
        settled(row["id"], user)
    paid = sum(row["amount"] for row in api("GET", "/orders", user=user)
               if row["status"] == "FINISHED")
    assert balance(user) == 9000 - paid
    with ThreadPoolExecutor(max_workers=12) as pool:
        ids = list(pool.map(lambda _: order(100, user), range(100)))
    count = sum(settled(oid, user)["status"] == "FINISHED" for oid in ids)
    assert count * 100 == 9000 - paid and balance(user) == 0
    print("OK  40 concurrent credits, 140 orders, no lost updates or overdraft")


def compose(*args):
    return subprocess.check_output(["docker", "compose", *args], text=True, timeout=90).strip()


def sql(service, query):
    return compose("exec", "-T", service+"-db", "psql", "-U", service,
                   "-v", "ON_ERROR_STOP=1", "-Atq", "-c", query)


def faults(ids):
    # Simulate ACK loss after publication by replaying the original outbox rows.
    keys = ",".join("'" + str(uuid.UUID(oid)) + "'" for oid in ids)
    credit(10000)  # Even previously unsuccessful orders could now be paid.
    for service in ("orders", "payments"):
        sql(service, f"UPDATE outbox SET sent_at=NULL WHERE order_id IN ({keys})")
        for _ in range(30):
            if sql(service, f"SELECT count(*) FROM outbox WHERE order_id IN ({keys}) "
                            "AND sent_at IS NOT NULL") == "3":
                break
            time.sleep(0.2)
        else:
            raise TimeoutError("replay "+service)
    assert settled(order(1))["status"] == "FINISHED"
    assert balance() == 16499
    assert [settled(oid)["status"] for oid in ids] == ["CANCELLED", "FINISHED", "CANCELLED"]
    assert sql("payments", f"SELECT count(*) FROM inbox WHERE order_id IN ({keys}) "
                           "AND processed_at IS NOT NULL") == "3"
    print("OK  Replayed both outboxes, no second debit or retry of refused orders")
    try:
        compose("stop", "rabbit")
        oid = order(499)
        assert sql("orders", f"SELECT sent_at IS NULL FROM outbox WHERE order_id='{uuid.UUID(oid)}'") == "t"
        assert api("GET", "/orders/"+oid)["status"] == "NEW"
    finally:
        compose("start", "rabbit")
    assert settled(oid)["status"] == "FINISHED" and balance() == 16000
    print("OK  Order accepted during RabbitMQ outage and paid after restart")

    # Keep the consumer offline until RabbitMQ restores the confirmed message.
    try:
        compose("stop", "payments")
        oid = order(1000)
        for _ in range(30):
            if sql("orders", f"SELECT sent_at IS NOT NULL FROM outbox "
                             f"WHERE order_id='{uuid.UUID(oid)}'") == "t":
                break
            time.sleep(0.2)
        else:
            raise TimeoutError("publisher confirm")
        assert api("GET", "/orders/"+oid)["status"] == "NEW"
        compose("restart", "rabbit")
    finally:
        compose("start", "payments")
    assert settled(oid)["status"] == "FINISHED" and balance() == 15000
    print("OK  Confirmed message survived broker restart with Payments offline")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--faults", action="store_true", help="Replay test messages and restart RabbitMQ")
    options = parser.parse_args()
    examples = scenarios()
    concurrent()
    if options.faults:
        faults(examples)
