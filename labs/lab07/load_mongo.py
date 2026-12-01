"""Lab 7, Part E (Option 2 only): load the feature table into a governed MongoDB 8.0 feature store.

Run from the repository folder after build_features.py, with the mongodb and ml profiles on:
    docker compose exec mlflow python labs/lab07/load_mongo.py

Creates, in the healthriskai database:
  - the ml_features collection, with a $jsonSchema validator and indexes
  - three views: v_training_features, v_test_features, and v_features_publishable (no small cells)
  - three custom roles and users: pipeline_writer (loads data), model_trainer (reads the training and test views),
    and analyst (reads only the publishable view)
Then it tests the governance rules: the validator rejects bad records, and each role can do only what it should.
Running it again rebuilds everything from scratch.
"""
import csv
import datetime
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from pymongo import MongoClient
from pymongo.errors import OperationFailure, WriteError

import contract

HOST = os.environ.get("MONGO_HOST", "mongodb:27017")
ADMIN = (os.environ.get("MONGO_ROOT_USER", "admin"), os.environ.get("MONGO_ROOT_PASSWORD", "healthriskai-lab"))
DB = "healthriskai"
COLLECTION = "ml_features"
# Local lab passwords only: the database listens on your own computer and holds no patient data.
USERS = {"pipeline_writer": "writer-lab", "model_trainer": "trainer-lab", "analyst": "analyst-lab"}

started = time.time()


def connect(user, password):
    return MongoClient(f"mongodb://{user}:{password}@{HOST}/?authSource={DB if user in USERS else 'admin'}",
                       serverSelectionTimeoutMS=10000)


def as_date(text):
    return datetime.datetime.strptime(text, "%Y-%m-%d")


INTS = ["visits", "visits_lag_1", "visits_lag_2", "visits_lag_12", contract.TARGET_FORECAST, contract.TARGET_GROWTH]
FLOATS = ["visits_avg_prev_3", "visits_avg_3", "yoy_change_pct", "chronic_share", "telehealth_share"]


def to_doc(row):
    doc = {"product": row["product"], "payer_group": row["payer_group"],
           "service_month": as_date(row["service_month"]), "target_month": as_date(row["target_month"]),
           "small_cell_flag": row["small_cell_flag"].lower() == "true", "split": row["split"]}
    for c in INTS:
        if row[c] != "":
            doc[c] = int(row[c])
    for c in FLOATS:
        if row[c] != "":
            doc[c] = float(row[c])
    return doc  # empty values are left out: the validator allows optional fields to be missing


VALIDATOR = {"$jsonSchema": {
    "bsonType": "object",
    "required": ["product", "payer_group", "service_month", "target_month", "visits", "small_cell_flag", "split"],
    "properties": {
        "product": {"bsonType": "string"},
        "payer_group": {"enum": contract.PAYER_GROUPS},
        "service_month": {"bsonType": "date"},
        "target_month": {"bsonType": "date"},
        "visits": {"bsonType": ["int", "long"], "minimum": 0},
        **{c: {"bsonType": ["int", "long"], "minimum": 0} for c in INTS[1:5]},
        contract.TARGET_GROWTH: {"enum": [0, 1]},
        **{c: {"bsonType": ["double", "int"]} for c in FLOATS},
        "small_cell_flag": {"bsonType": "bool"},
        "split": {"enum": ["train", "test"]},
    }}}

# ---------- Read the local feature table from build_features.py ----------
with open(contract.LOCAL_FEATURES, encoding="utf-8") as f:
    docs = [to_doc(r) for r in csv.DictReader(f)]
expected = {s: sum(d["split"] == s for d in docs) for s in ("train", "test")}
publishable = sum(not d["small_cell_flag"] for d in docs)
csv_visits = sum(d["visits"] for d in docs)

# ---------- Build the database as the administrator ----------
root = connect(*ADMIN)
db = root[DB]
for name in ("v_training_features", "v_test_features", "v_features_publishable", COLLECTION):
    db.drop_collection(name)
for user in USERS:
    if db.command("usersInfo", user)["users"]:
        db.command("dropUser", user)
    if db.command("rolesInfo", f"{user}_role")["roles"]:
        db.command("dropRole", f"{user}_role")

db.create_collection(COLLECTION, validator=VALIDATOR, validationLevel="strict", validationAction="error")
db[COLLECTION].create_index([("product", 1), ("payer_group", 1), ("service_month", 1)], unique=True,
                            name="one_row_per_series_month")
db[COLLECTION].create_index([("split", 1), ("target_month", 1)], name="split_target_month")
db.command("create", "v_training_features", viewOn=COLLECTION,
           pipeline=[{"$match": {"split": "train"}}, {"$project": {"_id": 0}}])
db.command("create", "v_test_features", viewOn=COLLECTION,
           pipeline=[{"$match": {"split": "test"}}, {"$project": {"_id": 0}}])
db.command("create", "v_features_publishable", viewOn=COLLECTION,
           pipeline=[{"$match": {"small_cell_flag": False}}, {"$project": {"_id": 0}}])

roles = {
    "pipeline_writer": [{"resource": {"db": DB, "collection": COLLECTION},
                         "actions": ["find", "insert", "update", "remove"]}],
    "model_trainer": [{"resource": {"db": DB, "collection": v}, "actions": ["find"]}
                      for v in ("v_training_features", "v_test_features")],
    "analyst": [{"resource": {"db": DB, "collection": "v_features_publishable"}, "actions": ["find"]}],
}
for user, privileges in roles.items():
    db.command("createRole", f"{user}_role", privileges=privileges, roles=[])
    db.command("createUser", user, pwd=USERS[user], roles=[f"{user}_role"])

# ---------- Load as pipeline_writer ----------
writer = connect("pipeline_writer", USERS["pipeline_writer"])[DB][COLLECTION]
writer.insert_many(docs, ordered=False)
loaded = writer.count_documents({})
mongo_visits = next(writer.aggregate([{"$group": {"_id": None, "v": {"$sum": "$visits"}}}]))["v"]


# ---------- Governance tests ----------
def rejected(doc):
    doc = dict(doc)
    try:
        writer.insert_one(doc)
    except WriteError as e:
        return e.code == 121  # DocumentValidationFailure
    writer.delete_one({"_id": doc["_id"]})  # it was accepted: remove it again
    return False


def denied(action):
    try:
        action()
    except OperationFailure as e:
        return e.code == 13  # Unauthorized
    return False


good = {k: v for k, v in docs[0].items() if k != "_id"}
good["service_month"] = datetime.datetime(1999, 1, 1)  # a month no real row uses
bad_visits = rejected(dict(good, visits=-5))
bad_payer = rejected(dict(good, payer_group="CASH"))
missing = rejected({k: v for k, v in good.items() if k != "visits"})

trainer = connect("model_trainer", USERS["model_trainer"])[DB]
train_rows = trainer["v_training_features"].count_documents({})
test_rows = trainer["v_test_features"].count_documents({})
trainer_denied = denied(lambda: trainer[COLLECTION].find_one())

analyst = connect("analyst", USERS["analyst"])[DB]
analyst_rows = analyst["v_features_publishable"].count_documents({})
analyst_small = analyst["v_features_publishable"].count_documents({"small_cell_flag": True})
analyst_read_denied = denied(lambda: analyst[COLLECTION].find_one())
analyst_test_denied = denied(lambda: analyst["v_test_features"].find_one())
analyst_write_denied = denied(lambda: analyst[COLLECTION].insert_one({"product": "X"}))

checks = [
    (f"Loaded rows = feature table ({loaded:,} = {len(docs):,})", loaded == len(docs)),
    (f"Loaded visits = feature table ({mongo_visits:,} = {csv_visits:,})", mongo_visits == csv_visits),
    ("Validator rejects negative visits", bad_visits),
    ("Validator rejects an unknown payer group (CASH)", bad_payer),
    ("Validator rejects a record with no visits field", missing),
    (f"model_trainer reads v_training_features ({train_rows:,} = {expected['train']:,})",
     train_rows == expected["train"]),
    (f"model_trainer reads v_test_features ({test_rows:,} = {expected['test']:,})", test_rows == expected["test"]),
    ("model_trainer cannot read the base collection", trainer_denied),
    (f"analyst reads v_features_publishable ({analyst_rows:,} rows, {analyst_small} small cells)",
     analyst_rows == publishable and analyst_small == 0),
    ("analyst cannot read the base collection or the test view", analyst_read_denied and analyst_test_denied),
    ("analyst cannot write", analyst_write_denied),
]
print("\n============ Lab 7 Option 2: MongoDB 8.0 governed feature store ============")
print(f"  Collection {DB}.{COLLECTION}: {loaded:,} documents, $jsonSchema validator, 2 indexes")
print("  Views: v_training_features, v_test_features, v_features_publishable")
print("  Roles: pipeline_writer, model_trainer, analyst")
print("------------------------------------------------------------------------------")
for text, ok in checks:
    print(f"  {text:<68} {'PASS' if ok else 'FAIL'}")
print("==============================================================================\n")

contract.log_lineage("lab07", "load_mongo", [contract.LOCAL_FEATURES], [f"mongodb://{DB}.{COLLECTION}"],
                     len(docs), loaded, started)
if not all(ok for _, ok in checks):
    raise SystemExit(1)
