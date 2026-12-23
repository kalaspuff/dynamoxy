#!/usr/bin/env bash
# Asks real DynamoDB the questions that the open issues #87, #93, #97 and #106 leave open: the
# answers no documentation, moto or dynoxide-rs capture gives, which the in-memory backend models.
#
#   AWS_PROFILE=<test-account-profile> AWS_REGION=eu-north-1 bash scripts/probe_dynamodb.sh [ROUND]
#
# ROUND 1 (the default) asks the first questions; its answers, from eu-north-1 on 2026-10-31, are
# in docs/parity/. ROUND 2 asks what those answers left open: exact size limits and how DynamoDB
# counts them, and some messages. ROUND 3 asks where LocalStack and dynamoxy's tests disagree:
# PartiQL errors for items that exist, PartiQL pages, Time to Live of a table created again, item
# collection metrics and binary values. ROUND 4 asks what MiniStack 1.6 began to refuse:
# DeleteTable while a table or an index is being created, a second UpdateTimeToLive within the
# hour, and the window of point-in-time restores; it also asks how a table answers reads and
# writes while it is being created, and whether an index can be deleted while another is being
# created. ROUND 5
# asks what a parallel scan does with an ExclusiveStartKey another segment returned (issue #328):
# DynamoDB's documentation says a Scan "must specify the same segment whose previous Scan returned"
# it, not whether it refuses another (dynamoxy refuses such cursors before the request). ROUND 6
# asks what tests/integration/test_backend_differential.py found the emulators disagreeing on:
# comparisons of missing attributes, a condition's first operand named again, paths into key
# attributes, REMOVE under a missing parent, an update of a key attribute whose condition fails,
# projections that match nothing in TransactGetItems, and whether a transaction's validation
# errors come as a whole or as cancellation reasons. ROUND 7 asks what round 6 left open: whether
# DynamoDB keeps the ClientRequestToken of a transaction it cancelled (issue #381, ADR 0046),
# updates of an item that does not exist, paths into index keys in every kind of read and write,
# which validation errors of a transaction refuse it as a whole and which cancel it with a reason,
# index keys over the key size limits in single writes and transactions, the 4 MB limits of
# transactions at the byte, and the emulators' remaining disagreements (docs/parity,
# "Differential fuzzing"). ROUND 8 asks everything docs/parity and ADR 0056 and 0058 named as open
# after round 7: what BatchGetItem returns of more than 1 MB of a partition, ADD and DELETE of a set in a
# list sent twice, which refusals keep a ClientRequestToken (another reason than a condition, a
# conflict, throttling, ExecuteTransaction) and for how long, empty and oversized table keys and empty
# member names, on-demand limits as DescribeTable shows them, the largest TransactGetItems, and
# point-in-time restores after the latest restorable time.
#
# It creates a few tables named dynamoxy-probe-<random>-*, writes to them, and deletes them at the
# end (also when interrupted: Ctrl-C once, then let the cleanup finish; it lists any table it could
# not delete, with the command that does). It costs cents: on-demand tables (round 1 also has one provisioned
# at 1 read and 1 write unit for a few minutes). Round 1 takes 15-30 minutes, mostly waiting for
# index creation and billing switches; round 2 about 5; round 4 15-40 (two indexes and a
# point-in-time restore); rounds 5, 6 and 7 a few minutes each, mostly waiting for their tables;
# round 8 about 15 (it waits for a token's ten minutes to pass; one table has 1 read and 1 write unit).
# Rounds use tables of their own, so several may run at the same time. Every request and answer goes to
# dynamoxy-probe-<round>-<time>.log, with 12-digit numbers (account ids) replaced by <account>;
# send that file back.
#
# Needs the AWS CLI (v1 or v2: binary values are written for the version found) and python3.
# DYNAMODB_PROBE_ENDPOINT=<url> sends everything to an emulator instead, to try the script out.
set -uo pipefail

REGION="${AWS_REGION:-${AWS_DEFAULT_REGION:-}}"
if [ -z "$REGION" ]; then
    echo "Set AWS_REGION (and AWS_PROFILE or credentials) first." >&2
    exit 2
fi
export AWS_PAGER=""
ENDPOINT_ARGS=()
if [ -n "${DYNAMODB_PROBE_ENDPOINT:-}" ]; then
    ENDPOINT_ARGS=(--endpoint-url "$DYNAMODB_PROBE_ENDPOINT")
fi

P="dynamoxy-probe-$(python3 -c 'import secrets; print(secrets.token_hex(3))')"
ROUND="${1:-1}"
case "$ROUND" in
1 | 2 | 3 | 4 | 5 | 6 | 7 | 8) ;;
*)
    echo "Unknown round $ROUND: give 1, 2, 3, 4, 5, 6, 7 or 8." >&2
    exit 2
    ;;
esac
LOG="dynamoxy-probe-$ROUND-$(date -u +%Y%m%dT%H%M%SZ).log"
TMP="$(mktemp -d)"
TABLES=()

ddb() { aws dynamodb "$@" --region "$REGION" "${ENDPOINT_ARGS[@]}" --output json; }

# AWS CLI v2 reads binary values (B) of JSON input as base64; v1 sends the text as the bytes, and
# base64-encodes it itself. The item generators write what makes the CLI send the intended bytes.
CLI_MAJOR="$(aws --version 2>&1 | sed -E 's|^aws-cli/([0-9]+).*|\1|')"
export CLI_MAJOR

# 12-digit numbers standing alone (account ids), not runs of digits inside longer numbers.
sanitize() { sed -E 's/(^|[^0-9])[0-9]{12}([^0-9]|$)/\1<account>\2/g; s/(^|[^0-9])[0-9]{12}([^0-9]|$)/\1<account>\2/g'; }

log() { echo "$*" | sanitize | tee -a "$LOG"; }

compact() { python3 -c '
import json, sys
text = sys.stdin.read()
try:
    print(json.dumps(json.loads(text)))
except ValueError:
    print(text.strip())'; }

# probe ID DESCRIPTION ARGS...: runs one DynamoDB call and logs its exit code, output and error.
# With BODY=1 it also logs DynamoDB's last response body (the CLI shows only the codes of a
# transaction's CancellationReasons, not their messages).
probe() {
    local id=$1 what=$2
    shift 2
    local out rc debug=()
    if [ -n "${BODY:-}" ]; then debug=(--debug); fi
    out=$(ddb "$@" "${debug[@]}" 2>"$TMP/err")
    rc=$?
    {
        echo "### $id: $what"
        echo "exit: $rc"
        if [ -n "$out" ]; then echo "out: $(compact <<<"$out" | head -c 3000)"; fi
        if [ -n "${BODY:-}" ]; then
            grep -E '^An error occurred' "$TMP/err" | sed 's/^/err: /' | head -c 3000
            echo "body: $(awk 'found { body = $0; found = 0 } /Response body:$/ { found = 1 } END { print body }' "$TMP/err" | head -c 3000)"
        elif [ -s "$TMP/err" ]; then
            echo "err: $(grep -v '^[[:space:]]*$' "$TMP/err" | head -c 3000)"
        fi
        echo
    } | sanitize | tee -a "$LOG"
}

# status TABLE: prints the table's status and each global index's, e.g. "ACTIVE gsi1=CREATING/backfilling".
status() {
    ddb describe-table --table-name "$1" 2>/dev/null | python3 -c '
import json, sys
try:
    t = json.load(sys.stdin)["Table"]
except Exception:
    print("MISSING"); sys.exit()
parts = [t["TableStatus"]]
for i in t.get("GlobalSecondaryIndexes", []):
    parts.append(i["IndexName"] + "=" + i["IndexStatus"] + ("/backfilling" if i.get("Backfilling") else ""))
print(" ".join(parts))'
}

# wait_active TABLE [SECONDS]: waits until the table and all its global indexes are ACTIVE.
wait_active() {
    local table=$1 limit=${2:-1200} start=$SECONDS s
    while :; do
        s=$(status "$table")
        if [ "$s" != "MISSING" ] && ! grep -qv '^ACTIVE$' <<<"$(tr ' ' '\n' <<<"$s" | sed 's/^[^=]*=//')"; then
            return 0
        fi
        if ((SECONDS - start > limit)) || { [ "$s" = "MISSING" ] && ((SECONDS - start > 60)); }; then
            log "!!! $table not active after ${limit}s: $s"
            return 1
        fi
        sleep 5
    done
}

create() { # create NAME ARGS...: creates a table and remembers to delete it
    TABLES+=("$1")
    BODY='' probe "setup" "create $1" create-table --table-name "$@" >/dev/null
}

cleanup() {
    trap - EXIT
    trap 'log "!!! cleanup stopped: delete what is left of the tables ${TABLES[*]:-} yourself (aws dynamodb delete-table --table-name NAME)"; exit 130' INT TERM
    log "## cleanup"
    local t
    for t in "${TABLES[@]}"; do
        # Deleted by the round itself, or never created (only when DynamoDB says so, not on another error).
        if grep -q ResourceNotFound <<<"$(ddb describe-table --table-name "$t" 2>&1 >/dev/null)"; then continue; fi
        case "$(status "$t")" in DELETING*) continue ;; esac
        wait_active "$t" 1800 >/dev/null 2>&1 # a restored table takes a while
        if ddb delete-table --table-name "$t" >/dev/null 2>"$TMP/err"; then
            log "deleted $t"
        elif ! grep -q ResourceNotFound "$TMP/err"; then
            log "!!! could not delete $t, delete it yourself: aws dynamodb delete-table --table-name $t ($(cat "$TMP/err"))"
        fi
    done
    rm -rf "$TMP"
    echo "Done. Send back $LOG"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

log "# dynamoxy DynamoDB probes, round $ROUND, $(date -u +%Y-%m-%dT%H:%M:%SZ), region $REGION, $(aws --version 2>&1)"
log "tables: $P-*"
echo

KEY_ATTRS=(AttributeName=pk,AttributeType=S AttributeName=sk,AttributeType=S)
KEY_SCHEMA=(AttributeName=pk,KeyType=HASH AttributeName=sk,KeyType=RANGE)

round1() {
# Item and request files: the large ones exceed what a command line argument may hold.
python3 - "$TMP" "$P" <<'EOF'
import json, sys
tmp, p = sys.argv[1], sys.argv[2]
KB = 1024

def s(v): return {"S": v}

def item(pk, sk, pad_kb=0, **extra):
    it = {"pk": s(pk), "sk": s(sk), **{k: s(v) for k, v in extra.items()}}
    if pad_kb:
        it["filler"] = s("a" * (pad_kb * KB))
    return it

def write(name, data):
    with open(f"{tmp}/{name}.json", "w") as f:
        json.dump(data, f)

# 97: attribute names of 65534, 65535 and 65536 bytes ("less than 64 KB"), in an item and through a placeholder.
for n in (65534, 65535, 65536):
    write(f"name{n}", {"pk": s("names"), "sk": s(str(n)), "n" * n: s("v")})
    write(f"names{n}", {"#n": "n" * n})
# 93: items of a table whose local index projects ALL (each item also counts its index entry?).
for kb in (150, 190, 210, 300):
    write(f"lsi{kb}", item("lsi", str(kb), kb, lsk="x"))
write("lsi300-unindexed", item("lsi", "300-unindexed", 300))
write("keys300", item("keys", "300", 300, lsk="x"))
write("pad60", {":v": s("b" * (60 * KB))})
write("transact-lsi210", [{"Put": {"TableName": f"{p}-lsi", "Item": item("lsi", "210-tx", 210, lsk="x")}}])
# 93: eleven items of 390 KB for TransactGetItems (4 MB of items read).
for i in range(11):
    write(f"big{i}", item("big", str(i), 390))
for count in (10, 11):
    write(f"get{count}", [{"Get": {"TableName": f"{p}-big", "Key": {"pk": s("big"), "sk": s(str(i))}}} for i in range(count)])
    write(f"update{count}", [
        {"Update": {
            "TableName": f"{p}-big",
            "Key": {"pk": s("upd"), "sk": s(str(i))},
            "UpdateExpression": "SET filler = :v",
            "ExpressionAttributeValues": {":v": s("c" * (390 * KB))},
        }}
        for i in range(count)
    ])
EOF

# A table with a KEYS_ONLY local index (pk, lsk) and a KEYS_ONLY global index (gk).
create "$P-idx" --billing-mode PAY_PER_REQUEST \
    --attribute-definitions "${KEY_ATTRS[@]}" AttributeName=lsk,AttributeType=S AttributeName=gk,AttributeType=S \
    --key-schema "${KEY_SCHEMA[@]}" \
    --local-secondary-indexes '[{"IndexName": "lsi", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "lsk", "KeyType": "RANGE"}], "Projection": {"ProjectionType": "KEYS_ONLY"}}]' \
    --global-secondary-indexes '[{"IndexName": "gsi", "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}], "Projection": {"ProjectionType": "KEYS_ONLY"}}]'
# A table with a local index that projects ALL.
create "$P-lsi" --billing-mode PAY_PER_REQUEST \
    --attribute-definitions "${KEY_ATTRS[@]}" AttributeName=lsk,AttributeType=S \
    --key-schema "${KEY_SCHEMA[@]}" \
    --local-secondary-indexes '[{"IndexName": "lsi", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "lsk", "KeyType": "RANGE"}], "Projection": {"ProjectionType": "ALL"}}]'
# A plain table for large transactions.
create "$P-big" --billing-mode PAY_PER_REQUEST --attribute-definitions "${KEY_ATTRS[@]}" --key-schema "${KEY_SCHEMA[@]}"
# A table with one global index, for billing switches.
create "$P-bill" --billing-mode PAY_PER_REQUEST \
    --attribute-definitions AttributeName=pk,AttributeType=S AttributeName=gk,AttributeType=S \
    --key-schema AttributeName=pk,KeyType=HASH \
    --global-secondary-indexes '[{"IndexName": "gsi1", "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}], "Projection": {"ProjectionType": "KEYS_ONLY"}}]'
# A table without indexes, to add two while the first is being created.
create "$P-gsi" --billing-mode PAY_PER_REQUEST --attribute-definitions AttributeName=pk,AttributeType=S --key-schema AttributeName=pk,KeyType=HASH

log "## 87: calls while a table is CREATING"
create "$P-ttl" --billing-mode PAY_PER_REQUEST --attribute-definitions AttributeName=pk,AttributeType=S --key-schema AttributeName=pk,KeyType=HASH
log "status right after create: $(status "$P-ttl")"
probe 87-ttl-creating "UpdateTimeToLive while the table is CREATING" \
    update-time-to-live --table-name "$P-ttl" --time-to-live-specification Enabled=true,AttributeName=expires
probe 87-update-creating "UpdateTable (add a global index) while the table is CREATING" \
    update-table --table-name "$P-ttl" --attribute-definitions AttributeName=gk,AttributeType=S \
    --global-secondary-index-updates '[{"Create": {"IndexName": "gsi1", "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}], "Projection": {"ProjectionType": "KEYS_ONLY"}}}]'

for t in idx lsi big bill gsi ttl; do wait_active "$P-$t"; done
log "tables active"
echo

log "## 106: filters and projections of attributes an index does not project"
probe setup "item" put-item --table-name "$P-idx" \
    --item '{"pk": {"S": "a"}, "sk": {"S": "1"}, "lsk": {"S": "x"}, "gk": {"S": "g"}, "secret": {"S": "s"}}' >/dev/null
sleep 2 # global indexes are eventually consistent
S_VALUES='{":p": {"S": "a"}, ":s": {"S": "s"}}'
G_VALUES='{":g": {"S": "g"}, ":s": {"S": "s"}}'
probe 106-lsi-filter "Query KEYS_ONLY local index, filter on an attribute it does not project" \
    query --table-name "$P-idx" --index-name lsi --key-condition-expression "pk = :p" --filter-expression "secret = :s" --expression-attribute-values "$S_VALUES"
probe 106-lsi-filter-all "same with Select=ALL_ATTRIBUTES" \
    query --table-name "$P-idx" --index-name lsi --select ALL_ATTRIBUTES --key-condition-expression "pk = :p" --filter-expression "secret = :s" --expression-attribute-values "$S_VALUES"
probe 106-lsi-filter-count "same with Select=COUNT" \
    query --table-name "$P-idx" --index-name lsi --select COUNT --key-condition-expression "pk = :p" --filter-expression "secret = :s" --expression-attribute-values "$S_VALUES"
probe 106-lsi-filter-projection "same with a projection of that attribute (fetches from the table)" \
    query --table-name "$P-idx" --index-name lsi --key-condition-expression "pk = :p" --filter-expression "secret = :s" --projection-expression "pk, secret" --expression-attribute-values "$S_VALUES"
probe 106-lsi-projection "Query KEYS_ONLY local index, projection of an attribute it does not project, no filter" \
    query --table-name "$P-idx" --index-name lsi --key-condition-expression "pk = :p" --projection-expression "pk, secret" --expression-attribute-values '{":p": {"S": "a"}}'
probe 106-lsi-entity-filter "Query KEYS_ONLY local index with dynamoxy's entity filter on _type, Select=ALL_ATTRIBUTES" \
    query --table-name "$P-idx" --index-name lsi --select ALL_ATTRIBUTES --key-condition-expression "pk = :p" --filter-expression "attribute_not_exists(#t) OR #t = :e" \
    --expression-attribute-names '{"#t": "_type"}' --expression-attribute-values '{":p": {"S": "a"}, ":e": {"S": "Thing"}}'
probe 106-gsi-filter "Query KEYS_ONLY global index, filter on an attribute it does not project" \
    query --table-name "$P-idx" --index-name gsi --key-condition-expression "gk = :g" --filter-expression "secret = :s" --expression-attribute-values "$G_VALUES"
probe 106-gsi-entity-filter "Query KEYS_ONLY global index with dynamoxy's entity filter on _type" \
    query --table-name "$P-idx" --index-name gsi --key-condition-expression "gk = :g" --filter-expression "attribute_not_exists(#t) OR #t = :e" \
    --expression-attribute-names '{"#t": "_type"}' --expression-attribute-values '{":g": {"S": "g"}, ":e": {"S": "Thing"}}'
probe 106-gsi-projection "Query KEYS_ONLY global index, projection of an attribute it does not project" \
    query --table-name "$P-idx" --index-name gsi --key-condition-expression "gk = :g" --projection-expression "pk, secret" --expression-attribute-values '{":g": {"S": "g"}}'
probe 106-gsi-key-filter "control: Query global index, filter on a projected key attribute" \
    query --table-name "$P-idx" --index-name gsi --key-condition-expression "gk = :g" --filter-expression "sk = :sk" --expression-attribute-values '{":g": {"S": "g"}, ":sk": {"S": "1"}}'
probe 106-lsi-scan-filter "Scan KEYS_ONLY local index, filter on an attribute it does not project" \
    scan --table-name "$P-idx" --index-name lsi --filter-expression "secret = :s" --expression-attribute-values '{":s": {"S": "s"}}'
probe 106-lsi-scan-projection "Scan KEYS_ONLY local index, projection of an attribute it does not project" \
    scan --table-name "$P-idx" --index-name lsi --projection-expression "pk, secret"
probe 106-gsi-scan-filter "Scan KEYS_ONLY global index, filter on an attribute it does not project" \
    scan --table-name "$P-idx" --index-name gsi --filter-expression "secret = :s" --expression-attribute-values '{":s": {"S": "s"}}'
probe 106-gsi-scan-projection "Scan KEYS_ONLY global index, projection of an attribute it does not project" \
    scan --table-name "$P-idx" --index-name gsi --projection-expression "pk, secret"

log "## 97: expression limits"
KEY='{"pk": {"S": "a"}, "sk": {"S": "1"}}'
for len in 255 256 257; do
    name="#$(printf 'n%.0s' $(seq 2 "$len"))"
    probe "97-name-placeholder-$len" "a #name placeholder of $len bytes (with the #)" \
        get-item --table-name "$P-idx" --key "$KEY" --projection-expression "$name" --expression-attribute-names "{\"$name\": \"x\"}"
    value=":$(printf 'v%.0s' $(seq 2 "$len"))"
    probe "97-value-placeholder-$len" "a :value placeholder of $len bytes (with the :)" \
        query --table-name "$P-idx" --key-condition-expression "pk = $value" --expression-attribute-values "{\"$value\": {\"S\": \"a\"}}"
done
for n in 65534 65535 65536; do
    probe "97-item-name-$n" "an item with an attribute name of $n bytes" \
        put-item --table-name "$P-idx" --item "file://$TMP/name$n.json"
    probe "97-expression-name-$n" "a projection of an attribute name of $n bytes, through a placeholder" \
        get-item --table-name "$P-idx" --key "$KEY" --projection-expression "#n" --expression-attribute-names "file://$TMP/names$n.json"
done
probe setup "item" put-item --table-name "$P-idx" --item '{"pk": {"S": "atype"}, "sk": {"S": "1"}, "a": {"S": "x"}, "b": {"S": "S"}}' >/dev/null
ATYPE_KEY='{"pk": {"S": "atype"}, "sk": {"S": "1"}}'
probe 97-attribute-type-path-filter "attribute_type(a, b) in a filter, b a path holding \"S\" (a is a string)" \
    query --table-name "$P-idx" --key-condition-expression "pk = :p" --filter-expression "attribute_type(a, b)" --expression-attribute-values '{":p": {"S": "atype"}}'
probe 97-attribute-type-path-condition "attribute_type(a, b) as an update condition" \
    update-item --table-name "$P-idx" --key "$ATYPE_KEY" --update-expression "SET c = :c" --condition-expression "attribute_type(a, b)" --expression-attribute-values '{":c": {"S": "c"}}'
probe 97-attribute-type-path-condition-names "attribute_type(#a, #b) as an update condition" \
    update-item --table-name "$P-idx" --key "$ATYPE_KEY" --update-expression "SET c = :c" --condition-expression "attribute_type(#a, #b)" \
    --expression-attribute-names '{"#a": "a", "#b": "b"}' --expression-attribute-values '{":c": {"S": "c"}}'
probe 97-attribute-type-control "control: attribute_type(a, :t)" \
    query --table-name "$P-idx" --key-condition-expression "pk = :p" --filter-expression "attribute_type(a, :t)" --expression-attribute-values '{":p": {"S": "atype"}, ":t": {"S": "S"}}'
probe 97-name-placeholder-dash "a #a-b name placeholder" \
    get-item --table-name "$P-idx" --key "$KEY" --projection-expression "#a-b" --expression-attribute-names '{"#a-b": "x"}'
probe 97-name-placeholder-dash-unused "a #a-b name placeholder that the expression does not use" \
    get-item --table-name "$P-idx" --key "$KEY" --projection-expression "pk" --expression-attribute-names '{"#a-b": "x"}'
probe 97-value-placeholder-dash "a :a-b value placeholder" \
    query --table-name "$P-idx" --key-condition-expression "pk = :a-b" --expression-attribute-values '{":a-b": {"S": "a"}}'
probe 97-value-placeholder-dash-unused "a :a-b value placeholder that the expression does not use" \
    query --table-name "$P-idx" --key-condition-expression "pk = :p" --expression-attribute-values '{":p": {"S": "a"}, ":a-b": {"S": "a"}}'
BODY=1 probe 97-tx-read-missing "ExecuteTransaction, one SELECT of a missing table" \
    execute-transaction --transact-statements "[{\"Statement\": \"SELECT * FROM \\\"$P-missing\\\" WHERE pk = 'a' AND sk = '1'\"}]"
BODY=1 probe 97-tx-read-missing-second "ExecuteTransaction, SELECTs of an existing and a missing table" \
    execute-transaction --transact-statements "[{\"Statement\": \"SELECT * FROM \\\"$P-idx\\\" WHERE pk = 'a' AND sk = '1'\"}, {\"Statement\": \"SELECT * FROM \\\"$P-missing\\\" WHERE pk = 'a' AND sk = '1'\"}]"
BODY=1 probe 97-tx-write-missing "control: ExecuteTransaction, one INSERT into a missing table" \
    execute-transaction --transact-statements "[{\"Statement\": \"INSERT INTO \\\"$P-missing\\\" VALUE {'pk': 'a', 'sk': '1'}\"}]"
BODY=1 probe 97-transact-get-missing "TransactGetItems of a missing table" \
    transact-get-items --transact-items "[{\"Get\": {\"TableName\": \"$P-missing\", \"Key\": $KEY}}]"

log "## 93: local index entries in the 400 KB item limit (index projects ALL)"
for kb in 150 190 210 300; do
    probe "93-lsi-put-$kb" "PutItem of a ${kb} KB item that the ALL local index holds" \
        put-item --table-name "$P-lsi" --item "file://$TMP/lsi$kb.json" --return-consumed-capacity INDEXES
done
probe 93-lsi-put-300-unindexed "control: PutItem of a 300 KB item without the index key" \
    put-item --table-name "$P-lsi" --item "file://$TMP/lsi300-unindexed.json"
probe 93-keys-only-put-300 "control: PutItem of a 300 KB item that a KEYS_ONLY local index holds" \
    put-item --table-name "$P-idx" --item "file://$TMP/keys300.json"
probe 93-lsi-update-150-to-210 "UpdateItem growing the 150 KB indexed item by 60 KB" \
    update-item --table-name "$P-lsi" --key '{"pk": {"S": "lsi"}, "sk": {"S": "150"}}' --update-expression "SET filler2 = :v" --expression-attribute-values "file://$TMP/pad60.json"
BODY=1 probe 93-lsi-transact-put-210 "TransactWriteItems Put of the 210 KB indexed item" \
    transact-write-items --transact-items "file://$TMP/transact-lsi210.json"

log "## 93: 4 MB of items in TransactGetItems"
for i in $(seq 0 10); do
    probe setup "390 KB item $i" put-item --table-name "$P-big" --item "file://$TMP/big$i.json" >/dev/null
done
BODY=1 probe 93-transact-get-10 "control: TransactGetItems of ten 390 KB items (3.9 MB)" \
    transact-get-items --transact-items "file://$TMP/get10.json" --query 'length(Responses)'
BODY=1 probe 93-transact-get-11 "TransactGetItems of eleven 390 KB items (4.3 MB)" \
    transact-get-items --transact-items "file://$TMP/get11.json" --query 'length(Responses)'
BODY=1 probe 93-transact-update-10 "control: TransactWriteItems of ten Updates writing 390 KB each" \
    transact-write-items --transact-items "file://$TMP/update10.json"
BODY=1 probe 93-transact-update-11 "TransactWriteItems of eleven Updates writing 390 KB each" \
    transact-write-items --transact-items "file://$TMP/update11.json"

log "## 87: billing switches of a table with a global index"
G1_THROUGHPUT='[{"Update": {"IndexName": "gsi1", "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}}}]'
probe 87-provisioned-without-index "switch to PROVISIONED with capacity for the table only" \
    update-table --table-name "$P-bill" --billing-mode PROVISIONED --provisioned-throughput ReadCapacityUnits=1,WriteCapacityUnits=1
wait_active "$P-bill"
log "status: $(status "$P-bill")"
probe 87-provisioned-with-index "control: switch to PROVISIONED with capacity for the table and the index" \
    update-table --table-name "$P-bill" --billing-mode PROVISIONED --provisioned-throughput ReadCapacityUnits=1,WriteCapacityUnits=1 \
    --global-secondary-index-updates "$G1_THROUGHPUT" --query 'TableDescription.TableStatus'
wait_active "$P-bill"
probe 87-describe-provisioned "the table, now provisioned" \
    describe-table --table-name "$P-bill" --query 'Table.{billing: BillingModeSummary.BillingMode, table: ProvisionedThroughput, indexes: GlobalSecondaryIndexes[].{name: IndexName, throughput: ProvisionedThroughput}}'
probe 87-create-index-without-throughput "add a global index without ProvisionedThroughput to the provisioned table" \
    update-table --table-name "$P-bill" --attribute-definitions AttributeName=gk2,AttributeType=S \
    --global-secondary-index-updates '[{"Create": {"IndexName": "gsi2", "KeySchema": [{"AttributeName": "gk2", "KeyType": "HASH"}], "Projection": {"ProjectionType": "KEYS_ONLY"}}}]'
wait_active "$P-bill"
probe 87-on-demand "switch back to PAY_PER_REQUEST" \
    update-table --table-name "$P-bill" --billing-mode PAY_PER_REQUEST --query 'TableDescription.TableStatus'
wait_active "$P-bill"
probe 87-describe-on-demand "the table, on-demand again: what remains of the capacity" \
    describe-table --table-name "$P-bill" --query 'Table.{billing: BillingModeSummary.BillingMode, table: ProvisionedThroughput, indexes: GlobalSecondaryIndexes[].{name: IndexName, throughput: ProvisionedThroughput, on_demand: OnDemandThroughput}}'
probe 87-on-demand-with-throughput "UpdateTable of the on-demand table giving the index ProvisionedThroughput" \
    update-table --table-name "$P-bill" --global-secondary-index-updates "$G1_THROUGHPUT"

log "## 87: a second global index while the first is being created"
probe setup "item" put-item --table-name "$P-gsi" --item '{"pk": {"S": "a"}, "ga": {"S": "x"}, "gb": {"S": "y"}}' >/dev/null
create_index() { # create_index ID DESCRIPTION INDEX ATTRIBUTE
    probe "$1" "$2" update-table --table-name "$P-gsi" --attribute-definitions "AttributeName=$4,AttributeType=S" \
        --global-secondary-index-updates "[{\"Create\": {\"IndexName\": \"$3\", \"KeySchema\": [{\"AttributeName\": \"$4\", \"KeyType\": \"HASH\"}], \"Projection\": {\"ProjectionType\": \"KEYS_ONLY\"}}}]" \
        --query 'TableDescription.[TableStatus, GlobalSecondaryIndexes[].[IndexName, IndexStatus]]'
}
create_index 87-first-index "create index gsia" gsia ga
log "status: $(status "$P-gsi")"
create_index 87-second-index-at-once "create index gsib right after (table UPDATING)" gsib gb
last="" tried=""
start=$SECONDS
while ((SECONDS - start < 1500)); do
    s=$(status "$P-gsi")
    if [ "$s" != "$last" ]; then
        log "after $((SECONDS - start))s: $s"
        last=$s
    fi
    if [ -z "$tried" ] && [[ "$s" == ACTIVE* ]] && [[ "$s" == *gsia=CREATING* ]]; then
        tried=1
        create_index 87-second-index-while-backfilling "create index gsib while the table is ACTIVE and gsia is still CREATING" gsib gb
        continue
    fi
    if [[ "$s" == ACTIVE* && "$s" != *CREATING* && "$s" != *UPDATING* ]]; then
        break
    fi
    sleep 3
done
[ -n "$tried" ] || log "the table was never ACTIVE while gsia was CREATING"
log "final: $(status "$P-gsi")"
}

round2() {
# Item and request files.
python3 - "$TMP" "$P" <<'EOF'
import base64, json, os, sys
tmp, p = sys.argv[1], sys.argv[2]
KB = 1024

def binary(size):
    """A B value the CLI sends as `size` bytes (see CLI_MAJOR)."""
    raw = "b" * size
    return {"B": base64.b64encode(raw.encode()).decode() if os.environ["CLI_MAJOR"] == "2" else raw}

def s(v): return {"S": v}

def write(name, data):
    with open(f"{tmp}/{name}.json", "w") as f:
        json.dump(data, f)

def sized(total, pk, sk, **extra):
    """An item of exactly `total` bytes by DynamoDB's count (names and string values in UTF-8)."""
    it = {"pk": s(pk), "sk": s(sk), **{k: s(v) for k, v in extra.items()}}
    used = sum(len(k) + len(v["S"]) for k, v in it.items()) + len("filler")
    it["filler"] = s("a" * (total - used))
    return it

# 93: the 400 KB limit of an item and its local index entries, at the byte. "lsk" makes the item an
# index entry; sort keys of one length keep the sizes comparable.
for total in (204690, 204700, 204740, 204750, 204751, 204760, 204790, 204800, 204801, 204850):
    write(f"all{total}", sized(total, "b", f"all{total}", lsk="x"))
for total in (409480, 409488, 409489, 409500, 409580, 409588, 409589, 409600):
    write(f"keys{total}", sized(total, "b", f"key{total}", lsk="x"))
for total in (409600, 409601):
    write(f"plain{total}", sized(total, "b", f"pla{total}"))

# 93: what TransactWriteItems counts as its payload ("Payload Size: N"), one change at a time.
def updates(table, count, value_size, pk="upd", expression="SET filler = :v", extra=None):
    actions = []
    for i in range(count):
        update = {
            "TableName": table,
            "Key": {"pk": s(pk), "sk": s(f"{i:02}")},
            "UpdateExpression": expression,
            "ExpressionAttributeValues": {":v": s("c" * value_size)},
        }
        update.update(extra or {})
        actions.append({"Update": update})
    return actions

big, longer = f"{p}-big", f"{p}-big-with-a-longer-name"
write("tx-base", updates(big, 11, 390 * KB))
data = updates(big, 11, 390 * KB, expression="SET filler = :v, note = :w")
for action in data:
    action["Update"]["ExpressionAttributeValues"][":w"] = s("x")
write("tx-expression", data)
write("tx-long-table", updates(longer, 11, 390 * KB))
write("tx-long-key", updates(big, 11, 390 * KB, pk="updupd"))
write("tx-condition", updates(big, 11, 390 * KB, extra={"ConditionExpression": "attribute_not_exists(absent)"}))
data = updates(big, 11, 390 * KB, expression="SET #f = :v")
for action in data:
    action["Update"]["ExpressionAttributeNames"] = {"#f": "filler"}
write("tx-names", data)
write("tx-puts", [{"Put": {"TableName": big, "Item": {"pk": s("upd"), "sk": s(f"{i:02}"), "filler": s("c" * (390 * KB))}}} for i in range(11)])
# Over 4,000,000 bytes, under 4 MiB (4,194,304): which "4 MB" is it?
write("tx-decimal", updates(big, 11, 363_700, pk="dec"))

# 93: what TransactGetItems counts towards 4 MB: binary items of 3.3 MB in all, whose response
# (base64) is 4.4 MB; and string items of 4,000,900 bytes in all (under 4 MiB).
for i in range(11):
    write(f"bin{i}", {"pk": s("bin"), "sk": s(f"{i:02}"), "blobby": binary(300 * KB)})
    write(f"dec{i}", {"pk": s("decget"), "sk": s(f"{i:02}"), "filler": s("d" * 363_700)})
for name, pk in (("get-bin", "bin"), ("get-dec", "decget")):
    write(name, [{"Get": {"TableName": big, "Key": {"pk": s(pk), "sk": s(f"{i:02}")}}} for i in range(11)])

# 97: attribute names of 64 KB in a map, in an update and behind write placeholders.
write("map-name", {"pk": s("names"), "sk": s("map"), "m": {"M": {"n" * 65536: s("v")}}})
for n in (65535, 65536):
    write(f"update-names{n}", {"#n": "n" * n})
write("long-key-names", {"#" + "n" * 255: "x"})
EOF

KEYS_LSI='[{"IndexName": "lsi", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "lsk", "KeyType": "RANGE"}], "Projection": {"ProjectionType": "KEYS_ONLY"}}]'
create "$P-idx" --billing-mode PAY_PER_REQUEST \
    --attribute-definitions "${KEY_ATTRS[@]}" AttributeName=lsk,AttributeType=S AttributeName=gk,AttributeType=S \
    --key-schema "${KEY_SCHEMA[@]}" --local-secondary-indexes "$KEYS_LSI" \
    --global-secondary-indexes '[{"IndexName": "gsi", "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}], "Projection": {"ProjectionType": "KEYS_ONLY"}}]'
create "$P-lsi" --billing-mode PAY_PER_REQUEST \
    --attribute-definitions "${KEY_ATTRS[@]}" AttributeName=lsk,AttributeType=S \
    --key-schema "${KEY_SCHEMA[@]}" \
    --local-secondary-indexes '[{"IndexName": "lsi", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "lsk", "KeyType": "RANGE"}], "Projection": {"ProjectionType": "ALL"}}]'
create "$P-keys" --billing-mode PAY_PER_REQUEST \
    --attribute-definitions "${KEY_ATTRS[@]}" AttributeName=lsk,AttributeType=S \
    --key-schema "${KEY_SCHEMA[@]}" --local-secondary-indexes "$KEYS_LSI"
create "$P-big" --billing-mode PAY_PER_REQUEST --attribute-definitions "${KEY_ATTRS[@]}" --key-schema "${KEY_SCHEMA[@]}"
create "$P-big-with-a-longer-name" --billing-mode PAY_PER_REQUEST --attribute-definitions "${KEY_ATTRS[@]}" --key-schema "${KEY_SCHEMA[@]}"
for t in idx lsi keys big big-with-a-longer-name; do wait_active "$P-$t"; done
log "tables active"
echo

log "## 106: more reads of attributes an index does not project"
probe setup "item" put-item --table-name "$P-idx" \
    --item '{"pk": {"S": "a"}, "sk": {"S": "1"}, "lsk": {"S": "x"}, "gk": {"S": "g"}, "secret": {"S": "s"}, "note": {"S": "o"}, "m": {"M": {"x": {"S": "s"}}}}' >/dev/null
sleep 2 # global indexes are eventually consistent
probe 106-lsi-scan-all-filter "Scan KEYS_ONLY local index, Select=ALL_ATTRIBUTES, filter on an attribute it does not project" \
    scan --table-name "$P-idx" --index-name lsi --select ALL_ATTRIBUTES --filter-expression "secret = :s" --expression-attribute-values '{":s": {"S": "s"}}'
probe 106-lsi-scan-projection-filter "Scan KEYS_ONLY local index, projection and filter of an attribute it does not project" \
    scan --table-name "$P-idx" --index-name lsi --projection-expression "pk, secret" --filter-expression "secret = :s" --expression-attribute-values '{":s": {"S": "s"}}'
probe 106-lsi-filter-nested "Query local index, filter on a nested path of an attribute it does not project" \
    query --table-name "$P-idx" --index-name lsi --key-condition-expression "pk = :p" --filter-expression "m.x = :s" --expression-attribute-values '{":p": {"S": "a"}, ":s": {"S": "s"}}'
probe 106-lsi-filter-size "Query local index, size() of an attribute it does not project" \
    query --table-name "$P-idx" --index-name lsi --key-condition-expression "pk = :p" --filter-expression "size(secret) > :n" --expression-attribute-values '{":p": {"S": "a"}, ":n": {"N": "0"}}'
probe 106-lsi-filter-two "Query local index, filter on two attributes it does not project (secret, then note)" \
    query --table-name "$P-idx" --index-name lsi --key-condition-expression "pk = :p" --filter-expression "secret = :s AND note = :o" --expression-attribute-values '{":p": {"S": "a"}, ":s": {"S": "s"}, ":o": {"S": "o"}}'
probe 106-lsi-filter-two-reversed "same, note first" \
    query --table-name "$P-idx" --index-name lsi --key-condition-expression "pk = :p" --filter-expression "note = :o AND secret = :s" --expression-attribute-values '{":p": {"S": "a"}, ":s": {"S": "s"}, ":o": {"S": "o"}}'
probe 106-lsi-filter-mixed "Query local index, filter on the global index's key and an attribute neither index holds" \
    query --table-name "$P-idx" --index-name lsi --key-condition-expression "pk = :p" --filter-expression "gk = :g AND secret = :s" --expression-attribute-values '{":p": {"S": "a"}, ":s": {"S": "s"}, ":g": {"S": "g"}}'
probe 106-gsi-projection-several "Query global index, projection of several attributes it does not project" \
    query --table-name "$P-idx" --index-name gsi --key-condition-expression "gk = :g" --projection-expression "note, m.x, pk, secret" --expression-attribute-values '{":g": {"S": "g"}}'
probe 106-gsi-scan-projection-filter "Scan global index, filter and projection of attributes it does not project" \
    scan --table-name "$P-idx" --index-name gsi --projection-expression "secret" --filter-expression "note = :o" --expression-attribute-values '{":o": {"S": "o"}}'

log "## 93: the 400 KB limit with local index entries, at the byte"
for total in 204690 204700 204740 204750 204751 204760 204790 204800 204801 204850; do
    probe "93-all-$total" "PutItem of a $total-byte item that an ALL local index holds" \
        put-item --table-name "$P-lsi" --item "file://$TMP/all$total.json"
done
for total in 409480 409488 409489 409500 409580 409588 409589 409600; do
    probe "93-keys-$total" "PutItem of a $total-byte item that a KEYS_ONLY local index holds (index entry: 18 bytes of keys)" \
        put-item --table-name "$P-keys" --item "file://$TMP/keys$total.json"
done
for total in 409600 409601; do
    probe "93-plain-$total" "control: PutItem of a $total-byte item, table without indexes" \
        put-item --table-name "$P-big" --item "file://$TMP/plain$total.json"
done

log "## 93: what TransactWriteItems counts as its payload"
for variant in base expression long-table long-key condition names puts decimal; do
    BODY=1 probe "93-tx-$variant" "TransactWriteItems, variant $variant" \
        transact-write-items --transact-items "file://$TMP/tx-$variant.json"
done

log "## 93: what TransactGetItems counts towards 4 MB"
for i in $(seq 0 10); do
    probe setup "binary item $i" put-item --table-name "$P-big" --item "file://$TMP/bin$i.json" >/dev/null
    probe setup "string item $i" put-item --table-name "$P-big" --item "file://$TMP/dec$i.json" >/dev/null
done
BODY=1 probe 93-get-binary "TransactGetItems of eleven 300 KB binary items (3.3 MB of items, 4.4 MB of base64)" \
    transact-get-items --transact-items "file://$TMP/get-bin.json" --query 'length(Responses)'
BODY=1 probe 93-get-decimal "TransactGetItems of eleven 363,700-byte string items (4,000,900 bytes, under 4 MiB)" \
    transact-get-items --transact-items "file://$TMP/get-dec.json" --query 'length(Responses)'

log "## 97: long names elsewhere"
KEY='{"pk": {"S": "a"}, "sk": {"S": "1"}}'
probe 97-map-key-65536 "an item with a map key of 65536 bytes" \
    put-item --table-name "$P-idx" --item "file://$TMP/map-name.json"
for n in 65535 65536; do
    probe "97-update-name-$n" "UpdateItem SET of an attribute name of $n bytes, through a placeholder" \
        update-item --table-name "$P-idx" --key "$KEY" --update-expression "SET #n = :v" --expression-attribute-names "file://$TMP/update-names$n.json" --expression-attribute-values '{":v": {"S": "v"}}'
done
probe 97-write-long-placeholder "PutItem with a 256-byte #name placeholder in its condition" \
    put-item --table-name "$P-idx" --item '{"pk": {"S": "w"}, "sk": {"S": "1"}}' \
    --condition-expression "attribute_not_exists(#$(printf 'n%.0s' $(seq 1 255)))" --expression-attribute-names "file://$TMP/long-key-names.json"
probe 97-write-dash-placeholder "PutItem with a #a-b placeholder in its condition" \
    put-item --table-name "$P-idx" --item '{"pk": {"S": "w"}, "sk": {"S": "2"}}' \
    --condition-expression "attribute_not_exists(#a-b)" --expression-attribute-names '{"#a-b": "x"}'
probe 97-write-attribute-type-path "PutItem with attribute_type(a, b) in its condition" \
    put-item --table-name "$P-idx" --item '{"pk": {"S": "w"}, "sk": {"S": "3"}}' --condition-expression "attribute_type(a, b)"
}

round3() {
python3 - "$TMP" <<'EOF'
import base64, json, os, sys
tmp = sys.argv[1]
raw = "b" * (300 * 1024)  # sent as these bytes (see CLI_MAJOR)
value = base64.b64encode(raw.encode()).decode() if os.environ["CLI_MAJOR"] == "2" else raw
with open(f"{tmp}/binary.json", "w") as f:
    json.dump({"pk": {"S": "bin"}, "sk": {"S": "1"}, "blobby": {"B": value}}, f)
EOF
create "$P-pq" --billing-mode PAY_PER_REQUEST --attribute-definitions "${KEY_ATTRS[@]}" --key-schema "${KEY_SCHEMA[@]}"
create "$P-lsi" --billing-mode PAY_PER_REQUEST \
    --attribute-definitions "${KEY_ATTRS[@]}" AttributeName=lsk,AttributeType=S \
    --key-schema "${KEY_SCHEMA[@]}" \
    --local-secondary-indexes '[{"IndexName": "lsi", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "lsk", "KeyType": "RANGE"}], "Projection": {"ProjectionType": "KEYS_ONLY"}}]'
create "$P-ttl" --billing-mode PAY_PER_REQUEST --attribute-definitions AttributeName=pk,AttributeType=S --key-schema AttributeName=pk,KeyType=HASH
for t in pq lsi ttl; do wait_active "$P-$t"; done
log "tables active"
echo

log "## PartiQL: an INSERT of an item that exists"
INSERT="INSERT INTO \\\"$P-pq\\\" VALUE {'pk': 'a', 'sk': '1'}"
NEW="INSERT INTO \\\"$P-pq\\\" VALUE {'pk': 'a', 'sk': '2'}"
probe setup "item" execute-statement --statement "INSERT INTO \"$P-pq\" VALUE {'pk': 'a', 'sk': '1'}" >/dev/null
BODY=1 probe pq-insert-existing "ExecuteStatement INSERT of an item that exists" \
    execute-statement --statement "INSERT INTO \"$P-pq\" VALUE {'pk': 'a', 'sk': '1'}"
BODY=1 probe pq-transaction-insert-existing "ExecuteTransaction: INSERT of a new item, then of one that exists" \
    execute-transaction --transact-statements "[{\"Statement\": \"$NEW\"}, {\"Statement\": \"$INSERT\"}]"
BODY=1 probe pq-batch-insert-existing "BatchExecuteStatement: INSERT of a new item, then of one that exists" \
    batch-execute-statement --statements "[{\"Statement\": \"$NEW\"}, {\"Statement\": \"$INSERT\"}]"
for sk in 3 4 5; do
    probe setup "item" execute-statement --statement "INSERT INTO \"$P-pq\" VALUE {'pk': 'a', 'sk': '$sk'}" >/dev/null
done
probe pq-select-page "ExecuteStatement SELECT with Limit=2: NextToken and LastEvaluatedKey" \
    execute-statement --statement "SELECT * FROM \"$P-pq\" WHERE pk = 'a'" --limit 2 --consistent-read

log "## Time to Live of a table created again"
probe setup "ttl" update-time-to-live --table-name "$P-ttl" --time-to-live-specification Enabled=true,AttributeName=expires >/dev/null
probe setup "delete" delete-table --table-name "$P-ttl" >/dev/null
ddb wait table-not-exists --table-name "$P-ttl"
# Created again without create(), which would list it twice for the cleanup.
probe setup "create $P-ttl again" create-table --table-name "$P-ttl" --billing-mode PAY_PER_REQUEST \
    --attribute-definitions AttributeName=pk,AttributeType=S --key-schema AttributeName=pk,KeyType=HASH >/dev/null
wait_active "$P-ttl"
probe ttl-recreated "DescribeTimeToLive of the table created again with the same name" \
    describe-time-to-live --table-name "$P-ttl"

log "## Item collection metrics (a table with a local index)"
probe icm-put "PutItem with ReturnItemCollectionMetrics=SIZE" \
    put-item --table-name "$P-lsi" --item '{"pk": {"S": "c"}, "sk": {"S": "1"}, "lsk": {"S": "x"}}' --return-item-collection-metrics SIZE
probe icm-batch "BatchWriteItem with ReturnItemCollectionMetrics=SIZE" \
    batch-write-item --request-items "{\"$P-lsi\": [{\"PutRequest\": {\"Item\": {\"pk\": {\"S\": \"c\"}, \"sk\": {\"S\": \"2\"}, \"lsk\": {\"S\": \"y\"}}}}]}" --return-item-collection-metrics SIZE
probe icm-transaction "TransactWriteItems with ReturnItemCollectionMetrics=SIZE" \
    transact-write-items --transact-items "[{\"Put\": {\"TableName\": \"$P-lsi\", \"Item\": {\"pk\": {\"S\": \"c\"}, \"sk\": {\"S\": \"3\"}, \"lsk\": {\"S\": \"z\"}}}}]" --return-item-collection-metrics SIZE

log "## Binary values"
probe binary-300k "PutItem of an item with 300 KB of binary (400 KB as base64)" \
    put-item --table-name "$P-pq" --item "file://$TMP/binary.json"
}

round4() {
log "## DeleteTable while the table is CREATING (the table has a global index gsi0 from the start)"
local del_args=(--billing-mode PAY_PER_REQUEST --attribute-definitions AttributeName=pk,AttributeType=S AttributeName=g0,AttributeType=S
    --key-schema AttributeName=pk,KeyType=HASH
    --global-secondary-indexes '[{"IndexName": "gsi0", "KeySchema": [{"AttributeName": "g0", "KeyType": "HASH"}], "Projection": {"ProjectionType": "KEYS_ONLY"}}]')
create "$P-del" "${del_args[@]}"
probe del-creating "DeleteTable of a table still CREATING" delete-table --table-name "$P-del"
log "status: $(status "$P-del")"
if [ "$(status "$P-del")" = "MISSING" ]; then # deleted (an emulator, whose tables are active at once)
    probe setup "create $P-del again" create-table --table-name "$P-del" "${del_args[@]}" >/dev/null
fi

log "## Reads and writes of a table still CREATING"
create "$P-new" --billing-mode PAY_PER_REQUEST --attribute-definitions AttributeName=pk,AttributeType=S --key-schema AttributeName=pk,KeyType=HASH
probe creating-describe "DescribeTable right after CreateTable" describe-table --table-name "$P-new"
probe creating-put "PutItem into the table still CREATING" put-item --table-name "$P-new" --item '{"pk": {"S": "a"}}'
probe creating-get "GetItem of the table still CREATING" get-item --table-name "$P-new" --key '{"pk": {"S": "a"}}'
probe creating-query "Query of the table still CREATING" query --table-name "$P-new" --key-condition-expression "pk = :a" \
    --expression-attribute-values '{":a": {"S": "a"}}'
probe creating-scan "Scan of the table still CREATING" scan --table-name "$P-new"
log "status after them: $(status "$P-new")"
wait_active "$P-new"
probe creating-get-active "GetItem of that item once the table is ACTIVE" get-item --table-name "$P-new" --key '{"pk": {"S": "a"}}' --consistent-read
probe setup "add an index to $P-new" update-table --table-name "$P-new" --attribute-definitions AttributeName=g,AttributeType=S \
    --global-secondary-index-updates '[{"Create": {"IndexName": "gsi", "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}], "Projection": {"ProjectionType": "KEYS_ONLY"}}}]' >/dev/null
log "status: $(status "$P-new")"
probe del-index-itself-creating "UpdateTable deleting that index while it is still CREATING" update-table --table-name "$P-new" \
    --global-secondary-index-updates '[{"Delete": {"IndexName": "gsi"}}]'
log "status: $(status "$P-new")"
local st
for _ in $(seq 900); do # until the index is backfilling (DynamoDB's guide: deletable then), ACTIVE or gone
    st=$(status "$P-new")
    case "$st" in *" gsi=CREATING/backfilling"* | *" gsi=ACTIVE"* | *" gsi=DELETING"* | MISSING) break ;; *" gsi="*) ;; *) break ;; esac
    sleep 1
done
log "status: $st"
if [[ "$st" == *" gsi=CREATING/backfilling"* ]]; then
    probe del-index-itself-backfilling "UpdateTable deleting that index while it is backfilling" update-table --table-name "$P-new" \
        --global-secondary-index-updates '[{"Delete": {"IndexName": "gsi"}}]'
    log "status: $(status "$P-new")"
else
    log "(del-index-itself-backfilling not asked: the index was not seen backfilling)"
fi
wait_active "$P-del"

log "## DeleteTable while a global index is CREATING"
probe setup "add an index" update-table --table-name "$P-del" --attribute-definitions AttributeName=g,AttributeType=S \
    --global-secondary-index-updates '[{"Create": {"IndexName": "gsi", "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}], "Projection": {"ProjectionType": "ALL"}}}]' >/dev/null
probe del-index-creating "DeleteTable while the index is CREATING" delete-table --table-name "$P-del"
log "status: $(status "$P-del")"
probe del-other-index-creating "UpdateTable deleting gsi0 (ACTIVE) while gsi is CREATING" update-table --table-name "$P-del" \
    --global-secondary-index-updates '[{"Delete": {"IndexName": "gsi0"}}]'
log "status: $(status "$P-del")"
for _ in $(seq 300); do # until the table is ACTIVE again, the index still CREATING (or gone)
    case "$(status "$P-del")" in "ACTIVE"*" gsi=CREATING"* | MISSING | "ACTIVE"*" gsi=ACTIVE"*) break ;; esac
    sleep 2
done
log "status: $(status "$P-del")"
probe del-index-backfilling "DeleteTable while the table is ACTIVE again and the index still CREATING" delete-table --table-name "$P-del"

log "## UpdateTimeToLive twice"
create "$P-ttl2" --billing-mode PAY_PER_REQUEST --attribute-definitions AttributeName=pk,AttributeType=S --key-schema AttributeName=pk,KeyType=HASH
wait_active "$P-ttl2"
probe ttl-enable "UpdateTimeToLive: enable" update-time-to-live --table-name "$P-ttl2" --time-to-live-specification Enabled=true,AttributeName=expires
probe ttl-describe "DescribeTimeToLive right after" describe-time-to-live --table-name "$P-ttl2"
probe ttl-disable "UpdateTimeToLive: disable at once" update-time-to-live --table-name "$P-ttl2" --time-to-live-specification Enabled=false,AttributeName=expires
probe ttl-enable-again "UpdateTimeToLive: enable again (already enabled)" update-time-to-live --table-name "$P-ttl2" --time-to-live-specification Enabled=true,AttributeName=expires

log "## Point-in-time restores"
probe setup "item" put-item --table-name "$P-ttl2" --item '{"pk": {"S": "before"}}' >/dev/null
probe pitr-enable "UpdateContinuousBackups: enable" update-continuous-backups --table-name "$P-ttl2" \
    --point-in-time-recovery-specification PointInTimeRecoveryEnabled=true
probe setup "item" put-item --table-name "$P-ttl2" --item '{"pk": {"S": "after"}}' >/dev/null
sleep 20
probe pitr-window "DescribeContinuousBackups 20 s after enabling it" describe-continuous-backups --table-name "$P-ttl2"
TABLES+=("$P-pitr-latest")
probe pitr-latest "RestoreTableToPointInTime with UseLatestRestorableTime" restore-table-to-point-in-time \
    --source-table-name "$P-ttl2" --target-table-name "$P-pitr-latest" --use-latest-restorable-time
TABLES+=("$P-pitr-now")
probe pitr-now "RestoreTableToPointInTime at the current time (after the latest restorable time)" restore-table-to-point-in-time \
    --source-table-name "$P-ttl2" --target-table-name "$P-pitr-now" --restore-date-time "$(date -u +%s)"
wait_active "$P-pitr-latest" 1800
probe pitr-latest-items "Scan of the table restored to the latest restorable time" scan --table-name "$P-pitr-latest"
}

round5() {
create "$P-seg" --billing-mode PAY_PER_REQUEST --attribute-definitions AttributeName=pk,AttributeType=S --key-schema AttributeName=pk,KeyType=HASH
wait_active "$P-seg"
python3 - "$TMP" "$P-seg" <<'EOF'
import json, sys
tmp, table = sys.argv[1], sys.argv[2]
for chunk in range(4):
    requests = [{"PutRequest": {"Item": {"pk": {"S": f"item-{n:03d}"}}}} for n in range(chunk * 25, chunk * 25 + 25)]
    with open(f"{tmp}/seg{chunk}.json", "w") as f:
        json.dump({table: requests}, f)
EOF
for chunk in 0 1 2 3; do probe setup "25 items" batch-write-item --request-items "file://$TMP/seg$chunk.json" >/dev/null; done
log "## A parallel scan's ExclusiveStartKey given to another segment"
probe seg-first "Scan segment 0 of 2, Limit=3: its LastEvaluatedKey" scan --table-name "$P-seg" --segment 0 --total-segments 2 --limit 3
START=$(ddb scan --table-name "$P-seg" --segment 0 --total-segments 2 --limit 3 | python3 -c 'import json, sys; print(json.dumps(json.load(sys.stdin)["LastEvaluatedKey"]))')
log "start key: $START"
probe seg-same "Scan segment 0 of 2 from that key (its own segment)" scan --table-name "$P-seg" --segment 0 --total-segments 2 --limit 3 --exclusive-start-key "$START"
BODY=1 probe seg-other "Scan segment 1 of 2 from that key (another segment)" scan --table-name "$P-seg" --segment 1 --total-segments 2 --limit 3 --exclusive-start-key "$START"
BODY=1 probe seg-other-total "Scan segment 0 of 4 from that key (another number of segments)" scan --table-name "$P-seg" --segment 0 --total-segments 4 --limit 3 --exclusive-start-key "$START"
BODY=1 probe seg-other-total-3 "Scan segment 3 of 4 from that key" scan --table-name "$P-seg" --segment 3 --total-segments 4 --limit 3 --exclusive-start-key "$START"
probe seg-whole "Scan of the whole table (no segment) from that key" scan --table-name "$P-seg" --limit 3 --exclusive-start-key "$START"
}

round6() {
create "$P-diff" --billing-mode PAY_PER_REQUEST \
    --attribute-definitions AttributeName=pk,AttributeType=S AttributeName=gk,AttributeType=S \
    --key-schema AttributeName=pk,KeyType=HASH \
    --global-secondary-indexes '[{"IndexName": "gsi", "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}], "Projection": {"ProjectionType": "ALL"}}]'
wait_active "$P-diff"
local T="$P-diff"
probe setup "item" put-item --table-name "$T" --item '{"pk": {"S": "x"}, "gk": {"S": "g"}, "a": {"S": "s"}, "b": {"S": "t"}, "m": {"M": {"x": {"N": "1"}}}}' >/dev/null

log "## Comparisons of missing attributes (MiniStack: equal; DynamoDB Local: = false, <> true)"
probe missing-eq "a condition q = r, both missing" put-item --table-name "$T" --item '{"pk": {"S": "y"}}' --condition-expression "q = r"
probe missing-ne "a condition q <> r, both missing" put-item --table-name "$T" --item '{"pk": {"S": "y"}}' --condition-expression "q <> r"
probe missing-ne-value "a condition q <> :v, q missing" put-item --table-name "$T" --item '{"pk": {"S": "y"}}' --condition-expression "q <> :v" --expression-attribute-values '{":v": {"N": "1"}}'

log "## A first operand its other operands name again (DynamoDB Local refuses each; dynoxide-rs captured contains)"
for expression in "a = a" "a < a" "m.x = m.x" "a IN (b, a)" "a BETWEEN b AND a" "begins_with(a, a)" "contains(a, a)" "attribute_type(a, a)" "size(a) = a"; do
    probe "distinct-${expression// /_}" "a filter $expression" scan --table-name "$T" --filter-expression "$expression"
done
probe distinct-placeholders "a filter #x = #y, both placeholders naming a" scan --table-name "$T" --filter-expression "#x = #y" --expression-attribute-names '{"#x": "a", "#y": "a"}'

log "## Paths into key attributes (DynamoDB Local: Key attributes must be scalars)"
probe keypath-projection "GetItem projecting pk.x" get-item --table-name "$T" --key '{"pk": {"S": "x"}}' --projection-expression "pk.x"
probe keypath-index-projection "GetItem projecting gk[0] (an index key)" get-item --table-name "$T" --key '{"pk": {"S": "x"}}' --projection-expression "gk[0]"
probe keypath-condition "PutItem with attribute_exists(gk.x)" put-item --table-name "$T" --item '{"pk": {"S": "y"}}' --condition-expression "attribute_exists(gk.x)"
probe keypath-update-operand "UpdateItem SET c = pk.x" update-item --table-name "$T" --key '{"pk": {"S": "x"}}' --update-expression "SET c = pk.x"
BODY=1 probe keypath-transaction "TransactWriteItems ConditionCheck attribute_exists(gk.x) (DynamoDB Local: ConditionalCheckFailed)" transact-write-items \
    --transact-items "[{\"ConditionCheck\": {\"TableName\": \"$T\", \"Key\": {\"pk\": {\"S\": \"x\"}}, \"ConditionExpression\": \"attribute_exists(gk.x)\"}}]"

log "## REMOVE and DELETE under a missing parent"
probe remove-missing-parent "UpdateItem REMOVE q.x (no q)" update-item --table-name "$T" --key '{"pk": {"S": "x"}}' --update-expression "REMOVE q.x"
probe remove-missing-item "UpdateItem REMOVE q.x of an item that does not exist" update-item --table-name "$T" --key '{"pk": {"S": "none"}}' --update-expression "REMOVE q.x"
probe delete-missing-parent "UpdateItem DELETE q.x :s (no q)" update-item --table-name "$T" --key '{"pk": {"S": "x"}}' --update-expression "DELETE q.x :s" --expression-attribute-values '{":s": {"SS": ["a"]}}'
probe remove-missing-member "UpdateItem REMOVE m.q (m a map without q)" update-item --table-name "$T" --key '{"pk": {"S": "x"}}' --update-expression "REMOVE m.q"
probe remove-creates "UpdateItem REMOVE a of an item that does not exist, ALL_NEW (DynamoDB Local adds the key)" update-item --table-name "$T" --key '{"pk": {"S": "new"}}' --update-expression "REMOVE a" --return-values ALL_NEW
probe remove-creates-get "GetItem of that item" get-item --table-name "$T" --key '{"pk": {"S": "new"}}' --consistent-read

log "## An update of a key attribute whose condition fails (dynoxide-rs: refused first; DynamoDB Local: the condition first)"
probe key-update-condition "UpdateItem SET pk = :v with attribute_exists(q)" update-item --table-name "$T" --key '{"pk": {"S": "x"}}' \
    --update-expression "SET pk = :v" --condition-expression "attribute_exists(q)" --expression-attribute-values '{":v": {"S": "y"}}'
probe same-path-projection "GetItem projecting a, a (conflict or overlap?)" get-item --table-name "$T" --key '{"pk": {"S": "x"}}' --projection-expression "a, a"
probe same-path-update "UpdateItem SET a = :v, a = :v (conflict or overlap?)" update-item --table-name "$T" --key '{"pk": {"S": "x"}}' \
    --update-expression "SET a = :v, a = :v" --expression-attribute-values '{":v": {"S": "y"}}'

log "## TransactGetItems projecting nothing of an item (MiniStack: no Item; DynamoDB Local: an empty Item)"
probe tget-empty-projection "TransactGetItems projecting q of the item" transact-get-items \
    --transact-items "[{\"Get\": {\"TableName\": \"$T\", \"Key\": {\"pk\": {\"S\": \"x\"}}, \"ProjectionExpression\": \"q\"}}]"

log "## Validation errors in transactions: as a whole, or as a cancellation reason"
BODY=1 probe tx-index-key-type "TransactWriteItems Put of gk as a number (DynamoDB Local: reason ValidationError)" transact-write-items \
    --transact-items "[{\"Put\": {\"TableName\": \"$T\", \"Item\": {\"pk\": {\"S\": \"z\"}, \"gk\": {\"N\": \"1\"}}}}]"
BODY=1 probe tx-index-key-empty "TransactWriteItems Update SET gk = '' (DynamoDB Local: as a whole)" transact-write-items \
    --transact-items "[{\"Update\": {\"TableName\": \"$T\", \"Key\": {\"pk\": {\"S\": \"x\"}}, \"UpdateExpression\": \"SET gk = :v\", \"ExpressionAttributeValues\": {\":v\": {\"S\": \"\"}}}}]"
BODY=1 probe tx-remove-missing-parent "TransactWriteItems Update REMOVE q.x (DynamoDB Local: as a whole)" transact-write-items \
    --transact-items "[{\"Update\": {\"TableName\": \"$T\", \"Key\": {\"pk\": {\"S\": \"x\"}}, \"UpdateExpression\": \"REMOVE q.x\"}}]"
BODY=1 probe tx-precision "TransactWriteItems Update SET n = :a + :b beyond 38 digits (DynamoDB Local: as a whole)" transact-write-items \
    --transact-items "[{\"Update\": {\"TableName\": \"$T\", \"Key\": {\"pk\": {\"S\": \"x\"}}, \"UpdateExpression\": \"SET n = :a + :b\", \"ExpressionAttributeValues\": {\":a\": {\"N\": \"1\"}, \":b\": {\"N\": \"1E+125\"}}}}]"

log "## An invalid index key value and a failing condition in one transaction update (DynamoDB Local: the condition first)"
BODY=1 probe tx-index-key-type-condition "TransactWriteItems Update SET gk = 1 (a number) with a failing condition" transact-write-items \
    --transact-items "[{\"Update\": {\"TableName\": \"$T\", \"Key\": {\"pk\": {\"S\": \"w\"}}, \"UpdateExpression\": \"SET gk = :v\", \"ConditionExpression\": \"a = :w\", \"ExpressionAttributeValues\": {\":v\": {\"N\": \"1\"}, \":w\": {\"S\": \"\"}}}}]"
BODY=1 probe tx-index-key-empty-condition "TransactWriteItems Update SET gk = '' with a failing condition" transact-write-items \
    --transact-items "[{\"Update\": {\"TableName\": \"$T\", \"Key\": {\"pk\": {\"S\": \"w\"}}, \"UpdateExpression\": \"SET gk = :v\", \"ConditionExpression\": \"a = :w\", \"ExpressionAttributeValues\": {\":v\": {\"S\": \"\"}, \":w\": {\"S\": \"\"}}}}]"

log "## Each action's reason when one fails validation and another its condition (DynamoDB Local: [ValidationError, ConditionalCheckFailed]; MiniStack: [ValidationError, None])"
BODY=1 probe tx-reasons-validation-condition "TransactWriteItems Update SET gk = 1 (a number), then a Put whose condition fails" transact-write-items \
    --transact-items "[{\"Update\": {\"TableName\": \"$T\", \"Key\": {\"pk\": {\"S\": \"w\"}}, \"UpdateExpression\": \"SET gk = :v\", \"ExpressionAttributeValues\": {\":v\": {\"N\": \"1\"}}}}, {\"Put\": {\"TableName\": \"$T\", \"Item\": {\"pk\": {\"S\": \"u\"}}, \"ConditionExpression\": \"a = :w\", \"ExpressionAttributeValues\": {\":w\": {\"S\": \"\"}}}}]"
BODY=1 probe tx-index-key-empty-condition-put "TransactWriteItems Update SET gk = '' with a failing condition, then a Put that succeeds" transact-write-items \
    --transact-items "[{\"Update\": {\"TableName\": \"$T\", \"Key\": {\"pk\": {\"S\": \"w\"}}, \"UpdateExpression\": \"SET gk = :v\", \"ConditionExpression\": \"a = :w\", \"ExpressionAttributeValues\": {\":v\": {\"S\": \"\"}, \":w\": {\"S\": \"\"}}}}, {\"Put\": {\"TableName\": \"$T\", \"Item\": {\"pk\": {\"S\": \"u\"}}}}]"

log "## size() of a number (MiniStack: a size; DynamoDB Local: no value, so the comparison is false)"
probe setup "an item with a number" put-item --table-name "$T" --item '{"pk": {"S": "n"}, "n": {"N": "5"}}' >/dev/null
BODY=1 probe size-number "a condition size(n) >= :zero, n a number" put-item --table-name "$T" --item '{"pk": {"S": "n"}, "n": {"N": "5"}}' \
    --condition-expression "size(n) >= :zero" --expression-attribute-values '{":zero": {"N": "0"}}'
BODY=1 probe size-number-filter "a scan filter size(n) >= :zero" scan --table-name "$T" \
    --filter-expression "size(n) >= :zero" --expression-attribute-values '{":zero": {"N": "0"}}'
BODY=1 probe tx-index-key-empty-condition-fails "TransactWriteItems Put whose condition fails, then Update SET gk = '' with a failing condition" transact-write-items \
    --transact-items "[{\"Put\": {\"TableName\": \"$T\", \"Item\": {\"pk\": {\"S\": \"u\"}}, \"ConditionExpression\": \"a = :w\", \"ExpressionAttributeValues\": {\":w\": {\"S\": \"\"}}}}, {\"Update\": {\"TableName\": \"$T\", \"Key\": {\"pk\": {\"S\": \"w\"}}, \"UpdateExpression\": \"SET gk = :v\", \"ConditionExpression\": \"a = :w\", \"ExpressionAttributeValues\": {\":v\": {\"S\": \"\"}, \":w\": {\"S\": \"\"}}}}]"

log "## Two problems in one transaction: which is reported (MiniStack: the size; the in-memory backend: the first item)"
python3 - "$T" "$TMP/two-problems.json" <<'PY'
import json, sys
table, path = sys.argv[1], sys.argv[2]
items = [
    {"Put": {"TableName": table, "Item": {"pk": {"S": "v1"}, "gk": {"N": "1"}}}},
    {"Put": {"TableName": table, "Item": {"pk": {"S": "v2"}, "z": {"S": "z" * 409700}}}},
]
json.dump(items, open(path, "w"))
PY
BODY=1 probe tx-type-then-size "TransactWriteItems Put of gk as a number, then a Put over 400 KB" transact-write-items \
    --transact-items "file://$TMP/two-problems.json"
}

# r7_tx ID DESCRIPTION FILE [ARGS...]: a TransactWriteItems of the actions in $TMP/FILE.json.
r7_tx() {
    local id=$1 what=$2 file=$3
    shift 3
    probe "$id" "$what" transact-write-items --transact-items "file://$TMP/$file.json" "$@"
}

round7() {
local BODY=1 # every answer's body, also an empty one ({}), which the CLI prints as nothing
local T="$P-r7" L="$P-r7l"
create "$T" --billing-mode PAY_PER_REQUEST \
    --attribute-definitions AttributeName=pk,AttributeType=S AttributeName=gk,AttributeType=S \
    --key-schema AttributeName=pk,KeyType=HASH \
    --global-secondary-indexes '[{"IndexName": "gsi", "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}], "Projection": {"ProjectionType": "ALL"}}]'
create "$L" --billing-mode PAY_PER_REQUEST \
    --attribute-definitions AttributeName=pk,AttributeType=S AttributeName=sk,AttributeType=S AttributeName=lk,AttributeType=S \
    --key-schema AttributeName=pk,KeyType=HASH AttributeName=sk,KeyType=RANGE \
    --local-secondary-indexes '[{"IndexName": "lsi", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "lk", "KeyType": "RANGE"}], "Projection": {"ProjectionType": "ALL"}}]'
wait_active "$T"
wait_active "$L"
python3 - "$TMP" "$T" "$L" <<'PY'
import base64, json, os, sys
tmp, t, l = sys.argv[1:]

def s(v): return {"S": v}
def n(v): return {"N": v}
written = {}
def write(name, data):
    written[name] = data
    with open(f"{tmp}/{name}.json", "w") as f:
        json.dump(data, f)
def key(pk): return {"pk": s(pk)}
def update(pk, expression=None, condition=None, values=None, table=t):
    action = {"TableName": table, "Key": key(pk) if isinstance(pk, str) else pk}
    if expression: action["UpdateExpression"] = expression
    if condition: action["ConditionExpression"] = condition
    if values: action["ExpressionAttributeValues"] = values
    return {"Update": action}
def put(item, condition=None, values=None, table=t):
    action = {"TableName": table, "Item": item}
    if condition: action["ConditionExpression"] = condition
    if values: action["ExpressionAttributeValues"] = values
    return {"Put": action}

v2 = os.environ.get("CLI_MAJOR") == "2"  # v2 reads B as base64, v1 sends the text's bytes
def b(data): return {"B": base64.b64encode(data).decode() if v2 else data.decode("latin-1")}
write("item-x", {"pk": s("x"), "gk": s("g"), "a": s("s"), "b": s("t"), "n": n("5"), "m": {"M": {"x": n("1")}}, "bin": b(b"\x01\x02")})
write("contains-binary", {":b": b(b"\x01")})
write("grows", {":v": s("y" * (150 * 1024))})
write("item-l", {"pk": s("x"), "sk": s("1"), "lk": s("l"), "a": s("s")})
fails = ("a = :no", {":no": s("no")})  # a condition that fails on x (a is "s") and on a missing item

# Tokens: a transaction cancelled for its condition, then the same token again.
for case in ("same", "holds", "other"):
    write(f"tok-{case}-first", [update(f"tok-{case}", "SET c = :one", "a = :two", {":one": n("1"), ":two": n("2")})])
    write(f"tok-{case}-other", [update(f"tok-{case}", "SET c = :one", "a = :two", {":one": n("9"), ":two": n("2")})])
write("tok-ok", [update("tok-ok", "SET c = :one", values={":one": n("1")})])
write("tok-ok-other", [update("tok-ok", "SET c = :one", values={":one": n("9")})])

# Updates of an item that does not exist, in transactions.
write("tx-missing-remove", [update("tx-gone-1", "REMOVE a")])
write("tx-missing-remove-nested", [update("tx-gone-2", "REMOVE q.x")])
write("tx-missing-delete", [update("tx-gone-3", "DELETE s :s", values={":s": {"SS": ["a"]}})])
write("tx-missing-remove-add", [update("tx-gone-4", "REMOVE a ADD c :one", values={":one": n("1")})])
write("tx-missing-remove-nested-set", [update("tx-gone-5", "REMOVE q.x SET c = :one", values={":one": n("1")})])

# Paths into index keys.
write("gk-batch-get", {t: {"Keys": [key("x")], "ProjectionExpression": "gk.x"}})
write("gk-tget", [{"Get": {"TableName": t, "Key": key("x"), "ProjectionExpression": "gk.x"}}])
write("gk-tget-index", [{"Get": {"TableName": t, "Key": key("x"), "ProjectionExpression": "gk[0]"}}])
write("gk-check-index", [{"ConditionCheck": {"TableName": t, "Key": key("x"), "ConditionExpression": "attribute_exists(gk[0])"}}])
write("gk-update-condition-tx", [update("x", "SET c = :one", "attribute_exists(gk.x)", {":one": n("1")})])
write("pk-check", [{"ConditionCheck": {"TableName": t, "Key": key("x"), "ConditionExpression": "attribute_exists(pk.x)"}}])
write("lk-check", [{"ConditionCheck": {"TableName": l, "Key": {"pk": s("x"), "sk": s("1")}, "ConditionExpression": "attribute_exists(lk.x)"}}])

# Transactions: refused as a whole, or cancelled with a ValidationError reason.
big = "z" * (300 * 1024)
write("item-big", {"pk": s("big"), "z": s(big)})
write("tx-put-gk-empty", [put({"pk": s("p1"), "gk": s("")})])
write("tx-put-gk-empty-condition", [put({"pk": s("p1"), "gk": s("")}, *fails)])
write("tx-put-gk-type-condition", [put({"pk": s("p1"), "gk": n("1")}, *fails)])
write("tx-put-key-type", [put({"pk": n("1")})])
write("tx-put-key-missing", [put({"a": s("1")})])
write("tx-update-key-type", [{"Update": {"TableName": t, "Key": {"pk": n("1")}, "UpdateExpression": "SET a = :v", "ExpressionAttributeValues": {":v": s("v")}}}])
write("tx-update-key", [update("x", "SET pk = :v", values={":v": s("y")})])
write("tx-update-grows", [update("big", "SET y = :v", values={":v": s("y" * (150 * 1024))})])
write("tx-put-big", [put({"pk": s("p2"), "z": s("z" * 409700)})])
write("tx-condition-then-big", [put({"pk": s("p3")}, *fails), put({"pk": s("p2"), "z": s("z" * 409700)})])
write("tx-gk-type-then-big-update", [put({"pk": s("p4"), "gk": n("1")}), update("big", "SET y = :v", values={":v": s("y" * (150 * 1024))})])
write("tx-add-to-string", [update("x", "ADD a :one", values={":one": n("1")})])
write("tx-plus-string", [update("x", "SET c = a + :one", values={":one": n("1")})])
write("tx-append-to-string", [update("x", "SET a = list_append(a, :l)", values={":l": {"L": [n("1")]}})])
write("tx-delete-from-string", [update("x", "DELETE a :s", values={":s": {"SS": ["s"]}})])
write("tx-distinct", [update("x", "SET c = :one", "a = a", {":one": n("1")})])
write("tx-put-overflow", [put({"pk": s("p5"), "n": n("1E+126")})])
write("tx-precision-condition", [update("x", "SET c = :a + :b", fails[0], {":a": n("1"), ":b": n("1E+125"), **fails[1]})])
write("tx-remove-missing-parent-condition", [update("x", "REMOVE q.x", *fails)])
write("tx-gk-empty-fallback", [update("x", "SET gk = if_not_exists(q, :v)", values={":v": s("")})])
write("tx-same-path", [update("x", "SET a = :v, a = :v", values={":v": s("v")})])
write("tx-pk-update-condition", [update("x", "SET c = :one", "attribute_exists(pk.x)", {":one": n("1")})])
write("tx-pk-update-operand", [update("x", "SET c = pk.x")])
write("tx-gk-update-operand", [update("x", "SET c = gk.x")])

# Index keys over the key size limits: gk, the global index's partition key (2048 bytes), and lk,
# the local index's sort key (1024 bytes), in a Put and an Update whose condition holds or fails.
# The updates change item ob of each table, which no other probe reads.
oversized = {"gk": (t, "g" * 2049, "g" * 2048), "lk": (l, "l" * 1025, "l" * 1024)}
for name, (table, too_long, longest) in oversized.items():
    def item_of(pk, value):
        item = {"pk": s(pk), name: s(value)}
        if table == l: item["sk"] = s("1")
        return item
    ob = {"pk": s("ob")} if table == t else {"pk": s("ob"), "sk": s("1")}
    write(f"item-ob-{name}", {**ob, "a": s("s")})
    for case in ("", "-holds", "-fails"):
        write(f"{name}-big-item{case}", item_of(f"ob-{name}-p{case}", too_long))
    write(f"{name}-limit-item", item_of(f"ob-{name}-limit", longest))
    write(f"{name}-big-key", ob)
    write(f"{name}-big-value", {":v": s(too_long)})
    write(f"{name}-big-value-fails", {":v": s(too_long), **fails[1]})
    holds_put, holds_update = "attribute_not_exists(pk)", "attribute_exists(a)"
    big_put = item_of(f"ob-{name}-tx", too_long)
    write(f"tx-{name}-big-put-holds", [put(big_put, holds_put, table=table)])
    write(f"tx-{name}-big-put-fails", [put(big_put, *fails, table=table)])
    write(f"tx-{name}-big-update-holds", [update(ob, f"SET {name} = :v", holds_update, {":v": s(too_long)}, table=table)])
    write(f"tx-{name}-big-update-fails", [update(ob, f"SET {name} = :v", fails[0], {":v": s(too_long), **fails[1]}, table=table)])
    write(f"tx-{name}-big-update-other-fails", [update(ob, f"SET {name} = :v", holds_update, {":v": s(too_long)}, table=table), put({"pk": s("p3")}, *fails)])

# The 4 MB limits of transactions at the byte, as 4 MiB (4,194,304 bytes) of item sizes: items
# m00..m10 come to exactly 4 MiB (each pk "mNN" and z: 6 bytes and the z's), m11 is m10 one byte
# larger, so m00..m09 with m11 come to 4 MiB and one byte.
def mib_item(i, extra=0):
    return {"pk": s(f"m{i:02}"), "z": s("z" * ((381_304 if i >= 10 else 381_300) - 6 + extra))}
mib = [mib_item(i) for i in range(11)]
mib_plus = mib[:10] + [mib_item(11, 1)]
assert sum(2 + 3 + 1 + len(i["z"]["S"]) for i in mib) == 4_194_304
write("tw-4mib", [put(i) for i in mib])
write("tw-4mib-plus", [put(i) for i in mib_plus])
for i, item in enumerate(mib + mib_plus[-1:]):
    write(f"item-m{i:02}", item)
write("tget-4mib", [{"Get": {"TableName": t, "Key": {"pk": i["pk"]}}} for i in mib])
write("tget-4mib-plus", [{"Get": {"TableName": t, "Key": {"pk": i["pk"]}}} for i in mib_plus])

# What QUIRKS still takes from the documentation or DynamoDB Local alone.
write("empty-key-tget", [{"Get": {"TableName": t, "Key": key("")}}])
write("empty-key-batch-write", {t: [{"PutRequest": {"Item": {"pk": s(""), "a": s("s")}}}]})
write("list-value", {":v": n("1"), ":l": {"L": [n("1")]}})
def short(value):
    if isinstance(value, str) and len(value) > 40:
        return f"<{len(value)} characters>"
    if isinstance(value, dict):
        return {k: short(v) for k, v in value.items()}
    if isinstance(value, list):
        return [short(v) for v in value]
    return value
for name in list(written):
    if name.startswith("tx-") and not name.startswith("tx-missing"):
        with open(f"{tmp}/{name}.desc", "w") as f:
            f.write(json.dumps(short(written[name])))
write("tget-same-path", [{"Get": {"TableName": t, "Key": key("x"), "ProjectionExpression": "a, a"}}])
write("tget-nested-path", [{"Get": {"TableName": t, "Key": key("x"), "ProjectionExpression": "m, m.x"}}])
PY
probe setup "item x" put-item --table-name "$T" --item "file://$TMP/item-x.json" >/dev/null
probe setup "item x of the table with a local index" put-item --table-name "$L" --item "file://$TMP/item-l.json" >/dev/null
probe setup "a 300 KB item" put-item --table-name "$T" --item "file://$TMP/item-big.json" >/dev/null
probe setup "item ob" put-item --table-name "$T" --item "file://$TMP/item-ob-gk.json" >/dev/null
probe setup "item ob of the table with a local index" put-item --table-name "$L" --item "file://$TMP/item-ob-lk.json" >/dev/null

log "## ClientRequestToken of a transaction cancelled for its condition (#381, ADR 0046; within 10 minutes)"
local case token
for case in same holds other; do
    token="p7-$case-$(python3 -c 'import secrets; print(secrets.token_hex(8))')"
    probe setup "item tok-$case, a = 1" put-item --table-name "$T" --item "{\"pk\": {\"S\": \"tok-$case\"}, \"a\": {\"N\": \"1\"}}" >/dev/null
    r7_tx "tok-$case-first" "a transaction whose condition (a = 2) fails, with a new token" "tok-$case-first" --client-request-token "$token"
    case $case in
    same) r7_tx tok-same-again "(a) the identical request with that token" tok-same-first --client-request-token "$token" ;;
    holds)
        probe setup "change tok-holds: a = 2, so that the condition holds" put-item --table-name "$T" --item '{"pk": {"S": "tok-holds"}, "a": {"N": "2"}}' >/dev/null
        r7_tx tok-holds-again "(b) the identical request with that token, the condition now holding" tok-holds-first --client-request-token "$token"
        ;;
    other) r7_tx tok-other-again "(c) another request (SET c = 9) with that token" tok-other-other --client-request-token "$token" ;;
    esac
    probe "tok-$case-get" "GetItem of tok-$case" get-item --table-name "$T" --key "{\"pk\": {\"S\": \"tok-$case\"}}" --consistent-read
done
token="p7-ok-$(python3 -c 'import secrets; print(secrets.token_hex(8))')"
r7_tx tok-ok-first "control: a transaction that succeeds, with a new token" tok-ok --client-request-token "$token"
r7_tx tok-ok-again "control: the identical request with that token" tok-ok --client-request-token "$token"
r7_tx tok-ok-other "control: another request (SET c = 9) with that token" tok-ok-other --client-request-token "$token"
probe tok-ok-get "GetItem of tok-ok" get-item --table-name "$T" --key '{"pk": {"S": "tok-ok"}}' --consistent-read

log "## Updates of an item that does not exist (round 6: REMOVE alone succeeds and stores nothing)"
local id expression values
for id in delete remove-add remove-set remove-nested remove-nested-set remove-delete no-expression; do
    values=()
    case $id in
    delete) expression="DELETE s :s"; values=(--expression-attribute-values '{":s": {"SS": ["a"]}}') ;;
    remove-add) expression="REMOVE a ADD c :one"; values=(--expression-attribute-values '{":one": {"N": "1"}}') ;;
    remove-set) expression="REMOVE a SET c = :one"; values=(--expression-attribute-values '{":one": {"N": "1"}}') ;;
    remove-nested) expression="REMOVE q.x" ;;
    remove-nested-set) expression="REMOVE q.x SET c = :one"; values=(--expression-attribute-values '{":one": {"N": "1"}}') ;;
    remove-delete) expression="REMOVE a DELETE s :s"; values=(--expression-attribute-values '{":s": {"SS": ["a"]}}') ;;
    no-expression) expression="" ;;
    esac
    if [ -n "$expression" ]; then
        probe "missing-$id" "UpdateItem $expression of an item that does not exist, ALL_NEW" update-item --table-name "$T" \
            --key "{\"pk\": {\"S\": \"gone-$id\"}}" --update-expression "$expression" "${values[@]}" --return-values ALL_NEW --return-consumed-capacity TOTAL
    else
        probe "missing-$id" "UpdateItem without an UpdateExpression of an item that does not exist, ALL_NEW" update-item --table-name "$T" \
            --key "{\"pk\": {\"S\": \"gone-$id\"}}" --return-values ALL_NEW --return-consumed-capacity TOTAL
    fi
    probe "missing-$id-get" "GetItem of that item" get-item --table-name "$T" --key "{\"pk\": {\"S\": \"gone-$id\"}}" --consistent-read
done
probe missing-remove-old "UpdateItem REMOVE a of an item that does not exist, ALL_OLD" update-item --table-name "$T" \
    --key '{"pk": {"S": "gone-old"}}' --update-expression "REMOVE a" --return-values ALL_OLD
probe missing-remove-updated "UpdateItem REMOVE a of an item that does not exist, UPDATED_NEW" update-item --table-name "$T" \
    --key '{"pk": {"S": "gone-updated"}}' --update-expression "REMOVE a" --return-values UPDATED_NEW
probe missing-remove-condition "UpdateItem REMOVE a of an item that does not exist, with attribute_not_exists(pk)" update-item --table-name "$T" \
    --key '{"pk": {"S": "gone-cond"}}' --update-expression "REMOVE a" --condition-expression "attribute_not_exists(pk)"
probe missing-remove-condition-get "GetItem of that item" get-item --table-name "$T" --key '{"pk": {"S": "gone-cond"}}' --consistent-read
probe missing-remove-sk "UpdateItem REMOVE a of an item that does not exist, in a table with a sort key and a local index" update-item --table-name "$L" \
    --key '{"pk": {"S": "gone"}, "sk": {"S": "1"}}' --update-expression "REMOVE a" --return-values ALL_NEW
probe missing-remove-sk-get "GetItem of that item" get-item --table-name "$L" --key '{"pk": {"S": "gone"}, "sk": {"S": "1"}}' --consistent-read
for id in remove remove-nested delete remove-add remove-nested-set; do
    r7_tx "tx-missing-$id" "TransactWriteItems: the same update ($id) of an item that does not exist, with its capacity" "tx-missing-$id" \
        --return-consumed-capacity TOTAL
done
for id in 1 2 3 4 5; do
    probe "tx-missing-get-$id" "GetItem of tx-gone-$id" get-item --table-name "$T" --key "{\"pk\": {\"S\": \"tx-gone-$id\"}}" --consistent-read
done
probe scan-missing "Scan of the table: what the updates of missing items stored" scan --table-name "$T" --consistent-read \
    --filter-expression "begins_with(pk, :g) OR begins_with(pk, :t)" --expression-attribute-values '{":g": {"S": "gone"}, ":t": {"S": "tx-gone"}}'

log "## Paths into an index key (round 6: GetItem projecting gk[0] taken, a PutItem condition on gk.x refused)"
probe gk-get "GetItem projecting gk.x" get-item --table-name "$T" --key '{"pk": {"S": "x"}}' --projection-expression "gk.x"
probe gk-get-missing "GetItem projecting gk.x of an item that does not exist" get-item --table-name "$T" --key '{"pk": {"S": "none"}}' --projection-expression "gk.x"
probe gk-batch-get "BatchGetItem projecting gk.x" batch-get-item --request-items "file://$TMP/gk-batch-get.json"
probe gk-tget "TransactGetItems projecting gk.x" transact-get-items --transact-items "file://$TMP/gk-tget.json"
probe gk-tget-index "TransactGetItems projecting gk[0]" transact-get-items --transact-items "file://$TMP/gk-tget-index.json"
probe gk-query "Query of the table projecting gk.x" query --table-name "$T" --key-condition-expression "pk = :x" \
    --expression-attribute-values '{":x": {"S": "x"}}' --projection-expression "gk.x"
probe gk-scan "Scan of the table projecting gk.x" scan --table-name "$T" --projection-expression "gk.x"
probe gk-query-index "Query of the index projecting gk.x" query --table-name "$T" --index-name gsi --key-condition-expression "gk = :g" \
    --expression-attribute-values '{":g": {"S": "g"}}' --projection-expression "gk.x"
probe gk-scan-index "Scan of the index projecting gk.x" scan --table-name "$T" --index-name gsi --projection-expression "gk.x"
probe gk-query-filter "Query of the table, filter attribute_exists(gk.x)" query --table-name "$T" --key-condition-expression "pk = :x" \
    --expression-attribute-values '{":x": {"S": "x"}}' --filter-expression "attribute_exists(gk.x)"
probe gk-scan-filter "Scan of the table, filter attribute_exists(gk.x)" scan --table-name "$T" --filter-expression "attribute_exists(gk.x)"
probe gk-scan-filter-index "Scan of the table, filter attribute_exists(gk[0])" scan --table-name "$T" --filter-expression "attribute_exists(gk[0])"
probe gk-scan-index-filter "Scan of the index, filter attribute_exists(gk.x)" scan --table-name "$T" --index-name gsi --filter-expression "attribute_exists(gk.x)"
probe gk-update-operand "UpdateItem SET c = gk.x" update-item --table-name "$T" --key '{"pk": {"S": "x"}}' --update-expression "SET c = gk.x"
probe gk-update-operand-function "UpdateItem SET c = if_not_exists(gk.x, :one)" update-item --table-name "$T" --key '{"pk": {"S": "x"}}' \
    --update-expression "SET c = if_not_exists(gk.x, :one)" --expression-attribute-values '{":one": {"N": "1"}}'
probe gk-update-target "UpdateItem SET gk.x = :one" update-item --table-name "$T" --key '{"pk": {"S": "x"}}' \
    --update-expression "SET gk.x = :one" --expression-attribute-values '{":one": {"N": "1"}}'
probe gk-update-remove "UpdateItem REMOVE gk.x" update-item --table-name "$T" --key '{"pk": {"S": "x"}}' --update-expression "REMOVE gk.x"
probe gk-update-condition "UpdateItem SET c = :one with attribute_exists(gk.x)" update-item --table-name "$T" --key '{"pk": {"S": "x"}}' \
    --update-expression "SET c = :one" --condition-expression "attribute_exists(gk.x)" --expression-attribute-values '{":one": {"N": "1"}}'
probe gk-put-condition-index "PutItem with attribute_exists(gk[0])" put-item --table-name "$T" --item '{"pk": {"S": "y"}}' --condition-expression "attribute_exists(gk[0])"
probe gk-delete-condition "DeleteItem with attribute_exists(gk.x)" delete-item --table-name "$T" --key '{"pk": {"S": "none"}}' --condition-expression "attribute_exists(gk.x)"
r7_tx gk-check-index "TransactWriteItems ConditionCheck attribute_exists(gk[0])" gk-check-index
r7_tx gk-update-condition-tx "TransactWriteItems Update with attribute_exists(gk.x)" gk-update-condition-tx
r7_tx pk-check "TransactWriteItems ConditionCheck attribute_exists(pk.x) (a table key)" pk-check
probe lk-get "GetItem projecting lk.x (a local index's sort key)" get-item --table-name "$L" --key '{"pk": {"S": "x"}, "sk": {"S": "1"}}' --projection-expression "lk.x"
probe sk-get "GetItem projecting sk.x (the table's sort key)" get-item --table-name "$L" --key '{"pk": {"S": "x"}, "sk": {"S": "1"}}' --projection-expression "sk.x"
probe lk-put-condition "PutItem with attribute_exists(lk.x)" put-item --table-name "$L" --item '{"pk": {"S": "y"}, "sk": {"S": "1"}}' --condition-expression "attribute_exists(lk.x)"
r7_tx lk-check "TransactWriteItems ConditionCheck attribute_exists(lk.x)" lk-check

log "## Transactions: refused as a whole, or cancelled with a ValidationError reason"
for id in tx-put-gk-empty tx-put-gk-empty-condition tx-put-gk-type-condition tx-put-key-type tx-put-key-missing tx-update-key-type \
    tx-update-grows tx-put-big tx-condition-then-big tx-gk-type-then-big-update tx-add-to-string tx-plus-string \
    tx-append-to-string tx-delete-from-string tx-distinct tx-put-overflow tx-precision-condition tx-remove-missing-parent-condition tx-gk-empty-fallback tx-same-path \
    tx-pk-update-condition tx-pk-update-operand tx-gk-update-operand \
    tx-update-key; do # last: an emulator may take it, and change item x
    r7_tx "$id" "TransactWriteItems $(cat "$TMP/$id.desc")" "$id"
done
probe tget-same-path "TransactGetItems projecting a, a" transact-get-items --transact-items "file://$TMP/tget-same-path.json"
probe tget-nested-path "TransactGetItems projecting m, m.x" transact-get-items --transact-items "file://$TMP/tget-nested-path.json"
probe put-gk-type-condition "PutItem of gk as a number with a failing condition" put-item --table-name "$T" \
    --item '{"pk": {"S": "p6"}, "gk": {"N": "1"}}' --condition-expression "a = :no" --expression-attribute-values '{":no": {"S": "no"}}'
probe put-gk-empty-condition "PutItem of gk as '' with a failing condition" put-item --table-name "$T" \
    --item '{"pk": {"S": "p6"}, "gk": {"S": ""}}' --condition-expression "a = :no" --expression-attribute-values '{":no": {"S": "no"}}'
probe update-gk-type-condition "UpdateItem SET gk = 1 (a number) with a failing condition" update-item --table-name "$T" --key '{"pk": {"S": "x"}}' \
    --update-expression "SET gk = :v" --condition-expression "a = :no" --expression-attribute-values '{":v": {"N": "1"}, ":no": {"S": "no"}}'
probe update-gk-empty-condition "UpdateItem SET gk = '' with a failing condition" update-item --table-name "$T" --key '{"pk": {"S": "x"}}' \
    --update-expression "SET gk = :v" --condition-expression "a = :no" --expression-attribute-values '{":v": {"S": ""}, ":no": {"S": "no"}}'
probe update-gk-empty-fallback "UpdateItem SET gk = if_not_exists(q, :v), :v '' (an empty value through a function)" update-item --table-name "$T" \
    --key '{"pk": {"S": "x"}}' --update-expression "SET gk = if_not_exists(q, :v)" --expression-attribute-values '{":v": {"S": ""}}'
probe update-precision-condition "UpdateItem SET c = :a + :b beyond 38 digits with a failing condition" update-item --table-name "$T" --key '{"pk": {"S": "x"}}' \
    --update-expression "SET c = :a + :b" --condition-expression "a = :no" --expression-attribute-values '{":a": {"N": "1"}, ":b": {"N": "1E+125"}, ":no": {"S": "no"}}'
probe precision-in-range "UpdateItem SET c = :a + :b, 1 + 1E+50 (39 digits, inside the range)" update-item --table-name "$T" --key '{"pk": {"S": "x"}}' \
    --update-expression "SET c = :a + :b" --expression-attribute-values '{":a": {"N": "1"}, ":b": {"N": "1E+50"}}'
probe precision-small "UpdateItem SET c = :a + :b, 1 + 1E-100" update-item --table-name "$T" --key '{"pk": {"S": "x"}}' \
    --update-expression "SET c = :a + :b" --expression-attribute-values '{":a": {"N": "1"}, ":b": {"N": "1E-100"}}'
probe precision-add "UpdateItem ADD n :b, n = 5 and :b = 1E+50" update-item --table-name "$T" --key '{"pk": {"S": "x"}}' \
    --update-expression "ADD n :b" --expression-attribute-values '{":b": {"N": "1E+50"}}'
probe precision-overflow-single "UpdateItem SET c = :a + :b, 1 + 1E+125 (as round 6's transaction)" update-item --table-name "$T" --key '{"pk": {"S": "x"}}' \
    --update-expression "SET c = :a + :b" --expression-attribute-values '{":a": {"N": "1"}, ":b": {"N": "1E+125"}}'
probe update-grows "UpdateItem growing the 300 KB item past 400 KB" update-item --table-name "$T" --key '{"pk": {"S": "big"}}' \
    --update-expression "SET y = :v" --expression-attribute-values "file://$TMP/grows.json"

log "## Index keys over the key size limits (gk: a global index's partition key, 2049 bytes; lk: a local index's sort key, 1025 bytes)"
local name table
for name in gk lk; do
    table=$T
    [ "$name" = lk ] && table=$L
    probe "put-$name-limit" "PutItem of $name at the limit ($([ "$name" = gk ] && echo 2048 || echo 1024) bytes)" put-item --table-name "$table" --item "file://$TMP/$name-limit-item.json"
    probe "put-$name-big" "PutItem of $name over the limit" put-item --table-name "$table" --item "file://$TMP/$name-big-item.json"
    probe "put-$name-big-holds" "PutItem of $name over the limit, condition attribute_not_exists(pk) holds" put-item --table-name "$table" \
        --item "file://$TMP/$name-big-item-holds.json" --condition-expression "attribute_not_exists(pk)"
    probe "put-$name-big-fails" "PutItem of $name over the limit, condition a = :no fails" put-item --table-name "$table" \
        --item "file://$TMP/$name-big-item-fails.json" --condition-expression "a = :no" --expression-attribute-values '{":no": {"S": "no"}}'
    probe "update-$name-big-holds" "UpdateItem SET $name over the limit, condition attribute_exists(a) holds" update-item --table-name "$table" \
        --key "file://$TMP/$name-big-key.json" --update-expression "SET $name = :v" --condition-expression "attribute_exists(a)" \
        --expression-attribute-values "file://$TMP/$name-big-value.json"
    probe "update-$name-big-fails" "UpdateItem SET $name over the limit, condition a = :no fails" update-item --table-name "$table" \
        --key "file://$TMP/$name-big-key.json" --update-expression "SET $name = :v" --condition-expression "a = :no" \
        --expression-attribute-values "file://$TMP/$name-big-value-fails.json"
    for id in put-holds put-fails update-holds update-fails update-other-fails; do
        r7_tx "tx-$name-big-$id" "TransactWriteItems $(cat "$TMP/tx-$name-big-$id.desc")" "tx-$name-big-$id"
    done
    probe "$name-big-count" "Scan counting the items stored with $name over the limit" scan --table-name "$table" --consistent-read \
        --select COUNT --filter-expression "size($name) > :n" --expression-attribute-values "{\":n\": {\"N\": \"$([ "$name" = gk ] && echo 2048 || echo 1024)\"}}"
done

log "## The 4 MB limits of transactions at the byte (4 MiB of item sizes, and one byte more)"
for id in 00 01 02 03 04 05 06 07 08 09 10 11; do
    probe setup "item m$id (381 KB)" put-item --table-name "$T" --item "file://$TMP/item-m$id.json" >/dev/null
done
r7_tx tw-4mib "TransactWriteItems of eleven Puts (m00..m10, written again) whose items come to 4,194,304 bytes" tw-4mib
r7_tx tw-4mib-plus "TransactWriteItems of eleven Puts (m00..m09, m11) whose items come to 4,194,305 bytes" tw-4mib-plus
probe tget-4mib "TransactGetItems of eleven items of 4,194,304 bytes in all" transact-get-items --transact-items "file://$TMP/tget-4mib.json" \
    --query 'length(Responses)'
probe tget-4mib-plus "TransactGetItems of eleven items of 4,194,305 bytes in all" transact-get-items --transact-items "file://$TMP/tget-4mib-plus.json" \
    --query 'length(Responses)'

log "## What QUIRKS takes from the documentation or DynamoDB Local alone"
probe empty-key-get "GetItem of the key pk = ''" get-item --table-name "$T" --key '{"pk": {"S": ""}}'
probe empty-key-tget "TransactGetItems of the key pk = ''" transact-get-items --transact-items "file://$TMP/empty-key-tget.json"
probe empty-key-batch-write "BatchWriteItem of an item with pk = ''" batch-write-item --request-items "file://$TMP/empty-key-batch-write.json"
probe add-to-string "UpdateItem ADD a :one, a a string" update-item --table-name "$T" --key '{"pk": {"S": "ob"}}' \
    --update-expression "ADD a :one" --expression-attribute-values '{":one": {"N": "1"}}'
probe add-string-value "UpdateItem ADD c :s, :s a string (a value of the wrong type for ADD)" update-item --table-name "$T" --key '{"pk": {"S": "ob"}}' \
    --update-expression "ADD c :s" --expression-attribute-values '{":s": {"S": "s"}}'
probe append-strings "UpdateItem SET c = list_append(:s, :s), :s a string" update-item --table-name "$T" --key '{"pk": {"S": "ob"}}' \
    --update-expression "SET c = list_append(:s, :s)" --expression-attribute-values '{":s": {"S": "s"}}'
probe compare-list "UpdateItem with the condition :v < :l, :l a list" update-item --table-name "$T" --key '{"pk": {"S": "ob"}}' \
    --update-expression "SET c = :v" --condition-expression ":v < :l" --expression-attribute-values "file://$TMP/list-value.json"
probe update-overlap "UpdateItem SET m = :v, m.x = :v (a path and a path inside it)" update-item --table-name "$T" --key '{"pk": {"S": "ob"}}' \
    --update-expression "SET m = :v, m.x = :v" --expression-attribute-values '{":v": {"N": "1"}}'
probe query-filter-key "Query with the filter pk = :x (a key attribute)" query --table-name "$T" --key-condition-expression "pk = :x" \
    --filter-expression "pk = :x" --expression-attribute-values '{":x": {"S": "x"}}'
probe query-key-ne "Query with the key condition pk = :x AND sk <> :a (on the sort key)" query --table-name "$L" \
    --key-condition-expression "pk = :x AND sk <> :a" --expression-attribute-values '{":x": {"S": "x"}, ":a": {"S": "2"}}'
probe query-key-type "Query with the key condition pk = :n, :n a number" query --table-name "$T" --key-condition-expression "pk = :n" \
    --expression-attribute-values '{":n": {"N": "1"}}'
probe query-between-reversed "Query with sk BETWEEN :b AND :a (bounds in the wrong order)" query --table-name "$L" \
    --key-condition-expression "pk = :x AND sk BETWEEN :b AND :a" --expression-attribute-values '{":x": {"S": "x"}, ":a": {"S": "1"}, ":b": {"S": "2"}}'
probe attribute-type-unknown "Scan filter attribute_type(a, :t), :t an unknown type name" scan --table-name "$T" \
    --filter-expression "attribute_type(a, :t)" --expression-attribute-values '{":t": {"S": "STRING"}}'

log "## Other answers the emulators disagree on"
probe clause-twice "UpdateItem SET a = :v SET b = :v (a clause twice)" update-item --table-name "$T" --key '{"pk": {"S": "x"}}' \
    --update-expression "SET a = :v SET b = :v" --expression-attribute-values '{":v": {"S": "v"}}'
probe begins-with-number "Scan filter begins_with(n, :s), n a number" scan --table-name "$T" --filter-expression "begins_with(n, :s)" \
    --expression-attribute-values '{":s": {"S": "5"}}'
probe contains-binary "Scan filter contains(bin, :b), bin holding the bytes 01 02, :b 01" scan --table-name "$T" --filter-expression "contains(bin, :b)" \
    --expression-attribute-values "file://$TMP/contains-binary.json"
probe missing-lt "Scan filter q < r, both missing" scan --table-name "$T" --filter-expression "q < r"
probe missing-in "Scan filter q IN (r, :v), q and r missing" scan --table-name "$T" --filter-expression "q IN (r, :v)" --expression-attribute-values '{":v": {"N": "1"}}'
probe missing-not-eq "Scan filter NOT (q = r), both missing" scan --table-name "$T" --filter-expression "NOT (q = r)"
probe set-same-operand "UpdateItem SET a = a (a path as its own operand, no comparison)" update-item --table-name "$T" --key '{"pk": {"S": "x"}}' --update-expression "SET a = a"
probe distinct-condition "UpdateItem with the condition a = a" update-item --table-name "$T" --key '{"pk": {"S": "x"}}' \
    --update-expression "SET c = :one" --condition-expression "a = a" --expression-attribute-values '{":one": {"N": "1"}}'
probe key-update-condition-holds "UpdateItem SET pk = :v with a condition that holds" update-item --table-name "$T" --key '{"pk": {"S": "x"}}' \
    --update-expression "SET pk = :v" --condition-expression "attribute_exists(a)" --expression-attribute-values '{":v": {"S": "y"}}'
}

# after SECONDS WHAT: waits until that many seconds after the round's first token ($r8_start).
r8_after() {
    local left=$(($1 - (SECONDS - r8_start)))
    if ((left > 0)); then
        log "(waiting $left s: $2)"
        sleep "$left"
    fi
}

# r8_read ID DESCRIPTION [ARGS...]: a BatchGetItem of $TMP/ID.json: how much came back, not what.
r8_read() {
    local id=$1 what=$2
    shift 2
    BODY='' probe "$id" "BatchGetItem of $what" batch-get-item --request-items "file://$TMP/$id.json" --return-consumed-capacity TOTAL "$@" \
        --query "{count: length(Responses.*[]), returned: Responses.*[].join('/', [pk.S, sk.S]), unprocessed: UnprocessedKeys.*.Keys[].join('/', [pk.S, sk.S]) | [], settings: UnprocessedKeys.*.[ConsistentRead, ProjectionExpression], capacity: ConsumedCapacity}"
}

# r8_load FILE: a BatchWriteItem of FILE, sent again until nothing of it is left unprocessed (a new
# partition takes about 1 MB of writes a second, and DynamoDB returns what it throttled).
r8_load() {
    local try
    cp "$1" "$TMP/load-left"
    for try in $(seq 30); do
        if ddb batch-write-item --request-items "file://$TMP/load-left" >"$TMP/load-out" 2>"$TMP/err"; then
            if ! python3 -c 'import json, sys
left = json.load(open(sys.argv[1])).get("UnprocessedItems") or {}
json.dump(left, open(sys.argv[2], "w"))
sys.exit(bool(left))' "$TMP/load-out" "$TMP/load-left"; then
                sleep 2
                continue
            fi
            log "loaded $(basename "$1" .json) in $try requests"
            return 0
        fi
        log "loading $(basename "$1" .json), try $try: $(grep -v '^[[:space:]]*$' "$TMP/err" | head -c 300)"
        sleep 2
    done
    log "!!! $(basename "$1" .json) is not fully loaded: what is asked of its items says nothing"
    return 1
}

r8_token() { echo "p8-$1-$(python3 -c 'import secrets; print(secrets.token_hex(8))')"; }

round8() {
local BODY=1 # every answer's body, also an empty one ({}), which the CLI prints as nothing
local B="$P-r8b" C="$P-r8c" O="$P-r8o" W="$P-r8w" t
for t in "$B" "$C"; do
    create "$t" --billing-mode PAY_PER_REQUEST --attribute-definitions "${KEY_ATTRS[@]}" --key-schema "${KEY_SCHEMA[@]}"
done
create "$O" --billing-mode PAY_PER_REQUEST --on-demand-throughput MaxReadRequestUnits=100,MaxWriteRequestUnits=50 \
    --attribute-definitions AttributeName=pk,AttributeType=S AttributeName=gk,AttributeType=S --key-schema AttributeName=pk,KeyType=HASH \
    --global-secondary-indexes '[{"IndexName": "gsi", "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}], "Projection": {"ProjectionType": "KEYS_ONLY"}, "OnDemandThroughput": {"MaxReadRequestUnits": 80, "MaxWriteRequestUnits": 40}}]'
create "$W" --provisioned-throughput ReadCapacityUnits=1,WriteCapacityUnits=1 \
    --attribute-definitions AttributeName=pk,AttributeType=S --key-schema AttributeName=pk,KeyType=HASH
for t in "$B" "$C" "$O" "$W"; do wait_active "$t"; done
python3 - "$TMP" "$B" "$C" "$W" <<'PY'
import json, sys
tmp, b, c, w = sys.argv[1:]
KB = 1024

def s(v): return {"S": v}
def n(v): return {"N": v}
def write(name, data):
    with open(f"{tmp}/{name}.json", "w") as f:
        json.dump(data, f)
def key(pk, sk="1"): return {"pk": s(pk), "sk": s(sk)}
def sized(pk, sk, size):  # an item of exactly `size` bytes
    return {**key(pk, sk), "z": s("z" * (size - 5 - len(pk) - len(sk)))}
def update(pk, expression, condition=None, values=None, table=b, sk="1"):
    action = {"TableName": table, "Key": key(pk, sk), "UpdateExpression": expression}
    if condition: action["ConditionExpression"] = condition
    if values: action["ExpressionAttributeValues"] = values
    return {"Update": action}

# What BatchGetItem returns: partitions of 3 MB, 1.8 MB, exactly 1 MiB and one byte less (each of these
# followed by a small item), and the same 30 items spread over 30 partitions.
MIB = 1024 * KB
items = [(b, sized("whole", f"{i:02}", 100 * KB)) for i in range(30)]
items += [(b, sized(f"spread{i:02}", "1", 100 * KB)) for i in range(30)]
items += [(b, sized("large", f"{i:02}", 300 * KB)) for i in range(6)]
for pk, less in (("exact", 0), ("under", 1)):
    items += [(b, sized(pk, f"{i:02}", 256 * KB - (less if i == 3 else 0))) for i in range(4)]
    items.append((b, key(pk, "04")))
items += [(b, sized("small", f"{i:02}", 4 * KB)) for i in range(100)]
items += [(c, sized("whole", f"{i:02}", 100 * KB)) for i in range(8)]
batches, batch, size = [], [], 0
for table, item in items:
    length = len(item.get("z", s(""))["S"]) + 100
    if batch and (size + length > 3 * MIB or len(batch) == 25):
        batches.append(batch)
        batch, size = [], 0
    batch.append((table, item))
    size += length
batches.append(batch)
for number, batch in enumerate(batches):
    request = {}
    for table, item in batch:
        request.setdefault(table, []).append({"PutRequest": {"Item": item}})
    write(f"load{number:02}", request)
def read(name, keys, table=b, **settings):
    write(name, {table: {"Keys": keys, **settings}})
whole = [key("whole", f"{i:02}") for i in range(30)]
read("bg-whole", whole)
read("bg-whole-again", whole)
read("bg-whole-reversed", whole[::-1])
read("bg-whole-consistent", whole, ConsistentRead=True)
read("bg-whole-projection", whole, ProjectionExpression="pk, sk")
read("bg-whole-missing", whole[:15] + [key("whole", f"none{i}") for i in range(5)])
read("bg-spread", [key(f"spread{i:02}") for i in range(30)])
read("bg-spread-projection", [key(f"spread{i:02}") for i in range(30)], ProjectionExpression="pk, sk")
read("bg-mixed", whole[:14] + [key(f"spread{i:02}") for i in range(14)] + [key("large", f"{i:02}") for i in range(6)])
read("bg-large", [key("large", f"{i:02}") for i in range(6)])
read("bg-exact", [key("exact", f"{i:02}") for i in range(5)])
read("bg-under", [key("under", f"{i:02}") for i in range(5)])
read("bg-small", [key("small", f"{i:02}") for i in range(100)])
write("bg-two-tables", {b: {"Keys": whole[:8]}, c: {"Keys": whole[:8]}})

# Sets that are elements of a list, or inside a map of one: (id, the item, the clause, its values).
x, y, z = {"SS": ["x"]}, {"SS": ["y"]}, {"SS": ["z"]}
cases = {
    "delete-empties": ({"l": {"L": [x, {"SS": ["x", "y"]}]}}, "DELETE l[0] :s", x),
    "delete-keeps": ({"l": {"L": [{"SS": ["x", "y"]}, x]}}, "DELETE l[0] :s", x),
    "delete-absent": ({"l": {"L": [y, x]}}, "DELETE l[0] :s", x),
    "delete-past-end": ({"l": {"L": [y]}}, "DELETE l[5] :s", x),
    "add": ({"l": {"L": [y, x]}}, "ADD l[0] :s", x),
    "add-past-end": ({"l": {"L": [y]}}, "ADD l[5] :s", x),
    "delete-in-map": ({"l": {"L": [{"M": {"tags": x}}, {"M": {"tags": {"SS": ["x", "y"]}}}]}}, "DELETE l[0].tags :s", x),
    "add-in-map": ({"l": {"L": [{"M": {}}, {"M": {}}]}}, "ADD l[0].tags :s", x),
    "delete-nested-list": ({"l": {"L": [{"L": [x, {"SS": ["x", "y"]}]}]}}, "DELETE l[0][0] :s", x),
    "delete-top": ({"tags": x}, "DELETE tags :s", x),
}
for name, (attributes, clause, value) in cases.items():
    write(f"set-{name}-item", {**key(f"set-{name}"), **attributes})
    write(f"set-{name}-key", key(f"set-{name}"))
    write(f"set-{name}-values", {":s": value})
    write(f"set-{name}-tx-item", {**key(f"set-{name}-tx"), **attributes})
    write(f"set-{name}-tx", [update(f"set-{name}-tx", clause, values={":s": value})])
    with open(f"{tmp}/set-{name}.clause", "w") as f:
        f.write(clause)
write("set-partiql-item", {**key("set-partiql"), "l": {"L": [x, {"SS": ["x", "y"]}]}})

# Tokens. Each "first" is refused or cancelled in its own way, "other" is another request that would be taken.
one, two = {":one": n("1")}, {":one": n("1"), ":two": n("2")}
for name in ("reason", "whole", "conflict", "throttled"):
    write(f"tok8-{name}-other", [update(f"tok8-{name}", "SET c = :one", values=one)])
write("tok8-reason", [{"Put": {"TableName": b, "Item": {"pk": n("1"), "sk": s("1")}}}])
write("tok8-whole", [{"Put": {"TableName": b, "Item": {**key("tok8-whole"), "z": s("z" * 409700)}}}])
write("tok8-conflict", [update(f"conflict{i:02}", "ADD n :one SET z = :z", values={**one, ":z": s("z" * KB)}) for i in range(100)])
write("tok8-throttled", [{"Put": {"TableName": w, "Item": {"pk": s(f"t{i:02}"), "z": s("z" * 900)}}} for i in range(100)])
for name in ("again", "late", "plain"):
    condition = "a = :two" if name != "plain" else None
    write(f"window-{name}", [update(f"window-{name}", "ADD n :one", condition, two if condition else one)])
    write(f"window-{name}-other", [update(f"window-{name}", "SET c = :one", values=one)])
def statement(value):
    return [{"Statement": f"UPDATE \"{b}\" SET c = ? WHERE pk = 'tok8-partiql' AND sk = '1' AND a = 2", "Parameters": [n(value)]}]
write("tok8-partiql", statement("1"))
write("tok8-partiql-other", statement("9"))

# Table keys that are empty or over their size limit (2048 and 1024 bytes), in each action of a transaction.
for name, bad in (("pk-big", key("k" * 2049)), ("pk-empty", key("")), ("sk-big", key("k", "s" * 1025)), ("sk-empty", key("k", ""))):
    target = {"TableName": b, "Key": bad}
    write(f"key-{name}", bad)
    write(f"key-{name}-put", [{"Put": {"TableName": b, "Item": {**bad, "a": s("a")}}}])
    write(f"key-{name}-update", [{"Update": {**target, "UpdateExpression": "SET a = :one", "ExpressionAttributeValues": one}}])
    write(f"key-{name}-delete", [{"Delete": target}])
    write(f"key-{name}-check", [{"ConditionCheck": {**target, "ConditionExpression": "attribute_not_exists(pk)"}}])
    write(f"key-{name}-get", [{"Get": target}])
    # After an action whose condition fails: refused as a whole, or a reason beside the other's?
    failing = update("none", "SET a = :one", "a = :two", two)
    write(f"key-{name}-after-failing", [failing, {"Put": {"TableName": b, "Item": bad}}])

# A nested map with a member whose name is empty.
empty = {"M": {"": n("1")}}
write("member-map", {**key("member"), "data": empty})
write("member-list", {**key("member"), "data": {"L": [empty]}})
write("member-value", {":v": empty})
write("member-batch", {b: [{"PutRequest": {"Item": {**key("member"), "data": empty}}}]})
write("member-tx-put", [{"Put": {"TableName": b, "Item": {**key("member"), "data": empty}}}])
write("member-tx-update", [update("member", "SET d = :v", values={":v": empty})])
write("member-tx-condition", [update("member", "SET d = :one", "attribute_not_exists(d) OR d = :v", {**one, ":v": empty})])

# TransactGetItems between 4,000,900 bytes (taken) and 4 MiB (refused): ten items and one that is changed.
for i in range(10):
    write(f"tg{i:02}", {b: [{"PutRequest": {"Item": sized("tget", f"{i:02}", 381_300)}}]})
write("tget8", [{"Get": {"TableName": b, "Key": key("tget", f"{i:02}")}} for i in range(11)])
PY

local r8_start=$SECONDS token id file name number
declare -A tokens
log "## How long a token lasts (asked again after 5 and 11.5 minutes)"
for name in again late plain; do
    tokens[$name]=$(r8_token "window-$name")
    probe setup "item window-$name, a = 1" put-item --table-name "$B" --item "{\"pk\": {\"S\": \"window-$name\"}, \"sk\": {\"S\": \"1\"}, \"a\": {\"N\": \"1\"}}" >/dev/null
    r7_tx "window-$name-0" "at 0 s: ADD n 1$([ "$name" = plain ] || echo " with the condition a = 2, which fails")" "window-$name" --client-request-token "${tokens[$name]}"
done
tokens[once]=$(r8_token window-once)
r7_tx window-once-0 "at 0 s: the first request of another token (a = 2 fails), which is not asked again before the end" window-again --client-request-token "${tokens[once]}"
log "## Point-in-time recovery, enabled now and asked for a restore once five minutes are over"
probe pitr8-enable "UpdateContinuousBackups: enable" update-continuous-backups --table-name "$C" \
    --point-in-time-recovery-specification PointInTimeRecoveryEnabled=true

log "## BatchGetItem of more than 1 MB of a partition (ADR 0058)"
for file in "$TMP"/load*.json; do
    r8_load "$file"
done
for name in whole large exact under small; do
    BODY='' probe "load-$name" "Query counting the items of partition $name" query --table-name "$B" --select COUNT --consistent-read \
        --key-condition-expression "pk = :p" --expression-attribute-values "{\":p\": {\"S\": \"$name\"}}" --query Count
done
r8_read bg-whole "30 items of 100 KB in one partition"
r8_read bg-whole-again "the same 30, again"
r8_read bg-whole-reversed "the same 30, the keys in the other order"
r8_read bg-whole-consistent "the same 30, with ConsistentRead"
r8_read bg-whole-projection "the same 30, projecting only their keys"
r8_read bg-whole-missing "15 of them, then 5 keys without an item in that partition"
r8_read bg-spread "30 items of 100 KB in 30 partitions"
r8_read bg-spread-projection "the same, projecting only their keys"
r8_read bg-mixed "14 items of 100 KB in one partition, 14 in 14 partitions, and 6 of 300 KB in another one"
r8_read bg-large "6 items of 300 KB in one partition (does the item that crosses 1 MB come back?)"
r8_read bg-exact "4 items of exactly 1 MiB together, then a small one, in one partition"
r8_read bg-under "4 items of 1 MiB less one byte together, then a small one"
r8_read bg-small "control: 100 items of 4 KB in one partition"
r8_read bg-two-tables "8 items of 100 KB of a partition key value in each of two tables"

log "## ADD and DELETE of a set that is a list's element, sent twice"
local clause
for id in delete-empties delete-keeps delete-absent delete-past-end add add-past-end delete-in-map add-in-map delete-nested-list delete-top; do
    clause=$(cat "$TMP/set-$id.clause")
    probe setup "item set-$id" put-item --table-name "$B" --item "file://$TMP/set-$id-item.json" >/dev/null
    probe setup "item set-$id-tx" put-item --table-name "$B" --item "file://$TMP/set-$id-tx-item.json" >/dev/null
    for number in 1 2; do
        probe "set-$id-$number" "UpdateItem $clause ($(cat "$TMP/set-$id-values.json")) of $(cat "$TMP/set-$id-item.json"), time $number, ALL_NEW" \
            update-item --table-name "$B" --key "file://$TMP/set-$id-key.json" --update-expression "$clause" \
            --expression-attribute-values "file://$TMP/set-$id-values.json" --return-values ALL_NEW
    done
    for number in 1 2; do
        r7_tx "set-$id-tx-$number" "the same in TransactWriteItems, time $number" "set-$id-tx"
        probe "set-$id-tx-$number-get" "GetItem after it" get-item --table-name "$B" --consistent-read \
            --key "{\"pk\": {\"S\": \"set-$id-tx\"}, \"sk\": {\"S\": \"1\"}}"
    done
done
for id in delete add; do
    probe setup "item set-partiql" put-item --table-name "$B" --item "file://$TMP/set-partiql-item.json" >/dev/null
    name=$([ "$id" = delete ] && echo "l[0]" || echo "l[5]")
    for number in 1 2; do
        probe "set-partiql-$id-$number" "PartiQL SET $name = set_$id($name, <<'x'>>) of l = [{x}, {x, y}], time $number" execute-statement \
            --statement "UPDATE \"$B\" SET $name = set_$id($name, <<'x'>>) WHERE pk = 'set-partiql' AND sk = '1' RETURNING ALL NEW *"
    done
done

log "## UPDATED_OLD of what an update removes, sent twice"
probe setup "item old" put-item --table-name "$B" --item '{"pk": {"S": "old"}, "sk": {"S": "1"}, "code": {"S": "c"}, "tags": {"SS": ["x"]}, "note": {"S": "n"}}' >/dev/null
for number in 1 2; do
    probe "old-remove-$number" "UpdateItem REMOVE code, UPDATED_OLD, time $number" update-item --table-name "$B" --key '{"pk": {"S": "old"}, "sk": {"S": "1"}}' \
        --update-expression "REMOVE code" --return-values UPDATED_OLD
    probe "old-delete-$number" "UpdateItem DELETE tags {x}, UPDATED_OLD, time $number" update-item --table-name "$B" --key '{"pk": {"S": "old"}, "sk": {"S": "1"}}' \
        --update-expression "DELETE tags :s" --expression-attribute-values '{":s": {"SS": ["x"]}}' --return-values UPDATED_OLD
    probe "old-set-remove-$number" "UpdateItem SET fresh = :f REMOVE note, UPDATED_OLD, time $number" update-item --table-name "$B" --key '{"pk": {"S": "old"}, "sk": {"S": "1"}}' \
        --update-expression "SET fresh = :f REMOVE note" --expression-attribute-values '{":f": {"S": "f"}}' --return-values UPDATED_OLD
done

log "## A nested map with an empty member name"
probe member-put "PutItem {\"data\": {\"M\": {\"\": 1}}}" put-item --table-name "$B" --item "file://$TMP/member-map.json"
probe member-put-list "PutItem with that map in a list" put-item --table-name "$B" --item "file://$TMP/member-list.json"
probe member-update "UpdateItem SET d = :v, :v that map" update-item --table-name "$B" --key '{"pk": {"S": "member"}, "sk": {"S": "1"}}' \
    --update-expression "SET d = :v" --expression-attribute-values "file://$TMP/member-value.json"
probe member-filter "Query with the filter d = :v, :v that map" query --table-name "$B" --key-condition-expression "pk = :p" --filter-expression "d = :v" \
    --expression-attribute-values '{":p": {"S": "member"}, ":v": {"M": {"": {"N": "1"}}}}'
probe member-batch "BatchWriteItem of that item" batch-write-item --request-items "file://$TMP/member-batch.json"
r7_tx member-tx-put "TransactWriteItems Put of that item" member-tx-put
r7_tx member-tx-update "TransactWriteItems Update SET d = :v, :v that map" member-tx-update
r7_tx member-tx-condition "TransactWriteItems Update with that map in its condition" member-tx-condition

log "## Table keys that are empty or too large, in transactions"
for name in pk-big pk-empty sk-big sk-empty; do
    probe "key-$name-single" "control: PutItem of a key with $name" put-item --table-name "$B" --item "file://$TMP/key-$name.json"
    for id in put update delete check after-failing; do
        r7_tx "key-$name-$id" "TransactWriteItems with a key with $name: $id" "key-$name-$id"
    done
    probe "key-$name-get" "TransactGetItems of that key" transact-get-items --transact-items "file://$TMP/key-$name-get.json"
done

log "## ClientRequestToken of requests refused otherwise than for a condition, and of ExecuteTransaction"
token=$(r8_token reason)
r7_tx tok8-reason-first "a transaction cancelled with a ValidationError reason (pk a number), with a new token" tok8-reason --client-request-token "$token"
r7_tx tok8-reason-other "another request, which would be taken, with that token" tok8-reason-other --client-request-token "$token"
r7_tx tok8-reason-same "the first request again" tok8-reason --client-request-token "$token"
token=$(r8_token whole)
r7_tx tok8-whole-first "a transaction refused as a whole (an item over 400 KB), with a new token" tok8-whole --client-request-token "$token"
r7_tx tok8-whole-other "another request, which would be taken, with that token" tok8-whole-other --client-request-token "$token"
probe setup "item tok8-partiql, a = 1" put-item --table-name "$B" --item '{"pk": {"S": "tok8-partiql"}, "sk": {"S": "1"}, "a": {"N": "1"}}' >/dev/null
token=$(r8_token partiql)
probe tok8-partiql-first "ExecuteTransaction UPDATE ... SET c = 1 whose condition (a = 2) fails, with a new token" execute-transaction \
    --transact-statements "file://$TMP/tok8-partiql.json" --client-request-token "$token"
probe tok8-partiql-other "another one (SET c = 9) with that token" execute-transaction --transact-statements "file://$TMP/tok8-partiql-other.json" --client-request-token "$token"
r7_tx tok8-partiql-write "a TransactWriteItems with that token" tok8-reason-other --client-request-token "$token"
probe setup "item tok8-partiql, a = 2" put-item --table-name "$B" --item '{"pk": {"S": "tok8-partiql"}, "sk": {"S": "1"}, "a": {"N": "2"}}' >/dev/null
probe tok8-partiql-same "the first one again, its condition now holding" execute-transaction --transact-statements "file://$TMP/tok8-partiql.json" --client-request-token "$token"
probe tok8-partiql-get "GetItem of that item" get-item --table-name "$B" --key '{"pk": {"S": "tok8-partiql"}, "sk": {"S": "1"}}' --consistent-read

log "## ClientRequestToken of transactions cancelled for a TransactionConflict: ten at once on the same 100 items"
local lost=() pids try
for try in 1 2 3 4 5 6 7 8; do
    pids=()
    for number in 0 1 2 3 4 5 6 7 8 9; do
        tokens[$try-$number]=$(r8_token "conflict-$try-$number")
        AWS_MAX_ATTEMPTS=1 ddb transact-write-items --transact-items "file://$TMP/tok8-conflict.json" \
            --client-request-token "${tokens[$try-$number]}" >/dev/null 2>"$TMP/conflict-$try-$number" &
        pids+=($!)
    done
    wait "${pids[@]}"
    for number in 0 1 2 3 4 5 6 7 8 9; do
        if grep -q TransactionConflict "$TMP/conflict-$try-$number"; then lost+=("$try-$number"); fi
    done
    log "try $try: ${#lost[@]} cancelled for a conflict so far"
    if ((${#lost[@]} >= 3)); then break; fi
done
if ((${#lost[@]} >= 3)); then
    log "the first: $(grep -v '^[[:space:]]*$' "$TMP/conflict-${lost[0]}" | head -c 600)"
    r7_tx tok8-conflict-other "another request, which would be taken, with the token of one cancelled for a conflict" tok8-conflict-other --client-request-token "${tokens[${lost[0]}]}"
    r7_tx tok8-conflict-other-2 "the same with the token of a second one" tok8-conflict-other --client-request-token "${tokens[${lost[1]}]}"
    probe tok8-conflict-before "n of an item, before" get-item --table-name "$B" --key '{"pk": {"S": "conflict00"}, "sk": {"S": "1"}}' --consistent-read --projection-expression n
    r7_tx tok8-conflict-same "the identical request with the token of a third one" tok8-conflict --client-request-token "${tokens[${lost[2]}]}"
    probe tok8-conflict-after "n of that item, after" get-item --table-name "$B" --key '{"pk": {"S": "conflict00"}, "sk": {"S": "1"}}' --consistent-read --projection-expression n
else
    log "(tok8-conflict-* not asked: too few conflicts)"
fi

log "## ClientRequestToken of a transaction throttled on a table with 1 write unit"
lost=()
for try in $(seq 12); do
    token=$(r8_token "throttled-$try")
    AWS_MAX_ATTEMPTS=1 ddb transact-write-items --transact-items "file://$TMP/tok8-throttled.json" --client-request-token "$token" >/dev/null 2>"$TMP/throttled"
    if grep -qE 'Throttl|ThroughputExceeded' "$TMP/throttled"; then
        log "try $try: $(grep -v '^[[:space:]]*$' "$TMP/throttled" | head -c 600)"
        lost=("$token")
        break
    fi
done
if ((${#lost[@]})); then
    r7_tx tok8-throttled-other "another request, of an on-demand table, with that token" tok8-throttled-other --client-request-token "${lost[0]}"
else
    log "(tok8-throttled-other not asked: nothing was throttled)"
fi

r8_after 300 "the tokens' second request"
probe setup "item window-late, a = 2" update-item --table-name "$B" --key '{"pk": {"S": "window-late"}, "sk": {"S": "1"}}' \
    --update-expression "SET a = :two" --expression-attribute-values '{":two": {"N": "2"}}' >/dev/null
r7_tx window-again-300 "at $((SECONDS - r8_start)) s: the identical request, cancelled again" window-again --client-request-token "${tokens[again]}"
r7_tx window-late-300 "at $((SECONDS - r8_start)) s: the identical request, its condition now holding" window-late --client-request-token "${tokens[late]}"
r7_tx window-plain-300 "at $((SECONDS - r8_start)) s: the identical request of the transaction that was applied" window-plain --client-request-token "${tokens[plain]}"
for name in late plain; do
    probe "window-$name-300-get" "GetItem: n" get-item --table-name "$B" --key "{\"pk\": {\"S\": \"window-$name\"}, \"sk\": {\"S\": \"1\"}}" --consistent-read
done

log "## The largest TransactGetItems (taken at 4,000,900 bytes, refused at 4,194,304)"
for number in 00 01 02 03 04 05 06 07 08 09; do
    r8_load "$TMP/tg$number.json"
done
local low=4000900 high=4194304 middle failures=0
while ((high - low > 48 && failures < 8)); do
    middle=$(((low + high) / 2))
    python3 -c 'import json, sys; print(json.dumps({"pk": {"S": "tget"}, "sk": {"S": "10"}, "z": {"S": "z" * (int(sys.argv[1]) - 3813000 - 11)}}))' "$middle" >"$TMP/tget-last.json"
    if ddb put-item --table-name "$B" --item "file://$TMP/tget-last.json" >/dev/null 2>"$TMP/tget-err" &&
        ddb transact-get-items --transact-items "file://$TMP/tget8.json" --query 'length(Responses)' >/dev/null 2>"$TMP/tget-err"; then
        low=$middle
        log "TransactGetItems of eleven items of $middle bytes: taken"
    else
        log "TransactGetItems of eleven items of $middle bytes: $(grep -v '^[[:space:]]*$' "$TMP/tget-err" | head -c 300)"
        if grep -q "Payload in response is too large" "$TMP/tget-err"; then
            high=$middle
        else # throttled, or another error: it says nothing of the limit, so the same size is asked again
            failures=$((failures + 1))
            sleep 5
        fi
    fi
done
log "tget-limit: the largest taken $low, the smallest refused $high"

r8_after 420 "more than five minutes of point-in-time recovery"
probe pitr8-window "DescribeContinuousBackups 7 minutes after enabling it" describe-continuous-backups --table-name "$C"
TABLES+=("$P-pitr8-now" "$P-pitr8-future" "$P-pitr8-before")
probe pitr8-now "RestoreTableToPointInTime at the current time, after the latest restorable time" restore-table-to-point-in-time \
    --source-table-name "$C" --target-table-name "$P-pitr8-now" --restore-date-time "$(date -u +%s)"
probe pitr8-future "the same an hour from now" restore-table-to-point-in-time \
    --source-table-name "$C" --target-table-name "$P-pitr8-future" --restore-date-time "$(($(date -u +%s) + 3600))"
probe pitr8-before "the same a day ago, before the earliest restorable time" restore-table-to-point-in-time \
    --source-table-name "$C" --target-table-name "$P-pitr8-before" --restore-date-time "$(($(date -u +%s) - 86400))"

r8_after 690 "the end of ten minutes from the tokens' first requests, not from their second"
r7_tx window-again-690 "at $((SECONDS - r8_start)) s: another request with the token cancelled at 0 and 300 s" window-again-other --client-request-token "${tokens[again]}"
r7_tx window-once-690 "at $((SECONDS - r8_start)) s: another request with the token cancelled at 0 s alone" window-again-other --client-request-token "${tokens[once]}"
r7_tx window-late-690 "at $((SECONDS - r8_start)) s: the identical request, cancelled at 0 s and applied at 300 s" window-late --client-request-token "${tokens[late]}"
r7_tx window-plain-690 "at $((SECONDS - r8_start)) s: the identical request, applied at 0 s and repeated at 300 s" window-plain --client-request-token "${tokens[plain]}"
for name in late plain; do
    probe "window-$name-690-get" "GetItem: n (2 when it was applied anew)" get-item --table-name "$B" --key "{\"pk\": {\"S\": \"window-$name\"}, \"sk\": {\"S\": \"1\"}}" --consistent-read
done

# Last: how long UpdateTable takes is not known, and the tokens above are asked by the clock.
log "## On-demand limits as DescribeTable shows them, set, set again, one of two changed, and removed with -1"
r8_limits() {
    wait_active "$O"
    BODY='' probe "$1" "DescribeTable: $2" describe-table --table-name "$O" \
        --query "Table.{status: TableStatus, table: OnDemandThroughput, index: GlobalSecondaryIndexes[0].OnDemandThroughput, keys: keys(GlobalSecondaryIndexes[0])}"
}
r8_limits limits-created "limits 100/50 of the table and 80/40 of its index, from CreateTable"
probe limits-same "UpdateTable with the limits the table has" update-table --table-name "$O" --on-demand-throughput MaxReadRequestUnits=100,MaxWriteRequestUnits=50
wait_active "$O"
probe limits-one "UpdateTable with MaxWriteRequestUnits=60 alone" update-table --table-name "$O" --on-demand-throughput MaxWriteRequestUnits=60
r8_limits limits-one-described "after it"
probe limits-index-one "UpdateTable with MaxReadRequestUnits=90 alone for the index" update-table --table-name "$O" \
    --global-secondary-index-updates '[{"Update": {"IndexName": "gsi", "OnDemandThroughput": {"MaxReadRequestUnits": 90}}}]'
r8_limits limits-index-one-described "after it"
probe limits-removed "UpdateTable with MaxReadRequestUnits=-1 for the table" update-table --table-name "$O" --on-demand-throughput MaxReadRequestUnits=-1
r8_limits limits-removed-described "after it"
probe limits-all-removed "UpdateTable with -1 for both limits of both" update-table --table-name "$O" --on-demand-throughput MaxReadRequestUnits=-1,MaxWriteRequestUnits=-1 \
    --global-secondary-index-updates '[{"Update": {"IndexName": "gsi", "OnDemandThroughput": {"MaxReadRequestUnits": -1, "MaxWriteRequestUnits": -1}}}]'
r8_limits limits-all-removed-described "after it"
}

"round$ROUND"
