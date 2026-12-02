"""Compare resumes before and after modifying only the request journal."""

import json

from generate import Conversation, ident
from loopback import RESUME, TAIL
from private_output import write_output
from reader import Journal, as_blocks, canon, is_billing_block, request_digest, sha, wire_digest  # pyright: ignore[reportMissingImports]

JOURNAL_TYPES = {"api-request", "api-request-blob", "api-request-shape"}


def journal_hash(message):
    return sha(canon(as_blocks(message), omit_cache_control=True))


def verify_hashes(root):
    capture = root / "capture"
    journal = Journal.parse((capture / "observed.jsonl").read_text())
    requests = json.loads((capture / "requests.json").read_bytes())
    wire = {wire_digest(row["body"], row["headers"]): row for row in requests}
    evidence = {"requests": [], "blobs": [], "shapes": []}
    paths = {}
    for row in journal.requests:
        request = wire.get(row["requestDigest"])
        keep = row["keep"]
        hashes = (paths[row["base"]][:keep] if keep else []) + row["tail"]
        paths[row["id"]] = hashes
        computed = [journal_hash(message) for message in request["messages"]] if request else []
        evidence["requests"].append({
            "id": row["id"], "request_digest_matches_wire": request is not None, "keep": keep,
            "tail_length": len(row["tail"]), "path_length": len(hashes),
            "wire_hashes_match": computed == hashes,
            "row_hashes_resolved": sum(h in journal.rows for h in hashes),
            "blob_hashes_resolved": sum(h in journal.blobs for h in hashes),
            "unresolved": [h for h in hashes if h not in journal.rows and h not in journal.blobs],
        })
    for stored, message in journal.blobs.items():
        evidence["blobs"].append({"hash": stored, "matches": journal_hash(message) == stored})
    for stored, shape in journal.shapes.items():
        evidence["shapes"].append({"hash": stored, "matches": sha(canon(shape)) == stored})
    if not evidence["requests"]:
        raise RuntimeError("observed capture has no api-request records")
    write_output(root / "hashes.json", (json.dumps(evidence, indent=2) + "\n").encode())
    return journal


def compare_requests(control, treatment):
    def comparable(body):
        return {key: [block for block in value if not is_billing_block(block)] if key == "system" else value
                for key, value in body.items() if key != "metadata"}

    keys = control["body"].keys() | treatment["body"].keys()
    return {"same_body_bytes": control["sha256"] == treatment["sha256"],
            "different_keys": sorted(key for key in keys if control["body"].get(key) != treatment["body"].get(key)),
            "same_messages": control["messages"] == treatment["messages"],
            "same_except_billing_and_metadata": comparable(control["body"]) == comparable(treatment["body"]),
            "same_betas": control["headers"] == treatment["headers"]}


def experiment(root, seed, seed_meta, run):
    journal = verify_hashes(root)
    original = (root / "capture" / "observed.jsonl").read_bytes().splitlines(keepends=True)
    original_result, original_request = run("journal-original", original, seed_meta["session"])
    stripped = [line for line in original if json.loads(line)["type"] not in JOURNAL_TYPES]
    stripped_result, stripped_request = run("journal-stripped", stripped, seed_meta["session"])
    for request in (original_request, stripped_request):
        if not all(token in str(request["messages"]) for token in ("SEED-TAIL-2", RESUME)):
            raise RuntimeError("resume did not see the last captured tail turn and next prompt")

    session = ident()
    conversation = Conversation(seed, session)
    synth = list(conversation.tail(4))
    last_request = journal.requests[-1]
    shape_hash = last_request["shapeHash"]
    shape = next(row for row in seed.rows if row["type"] == "api-request-shape" and row["shapeHash"] == shape_hash)
    # Name only the first synthetic turn. The second turn is still in the parent chain.
    named = [{key: row["message"][key] for key in ("role", "content")} for row in synth[:2]]
    hand = {key: last_request[key] for key in ("type", "version", "querySource", "shapeHash", "params")}
    hand.update(sessionId=session, id=ident(), timestamp=synth[-1]["timestamp"], keep=0,
                tail=[journal_hash(message) for message in named], cacheControl=[],
                requestDigest=request_digest({**hand["params"], **shape["shape"], "messages": named}))
    plain_result, plain_request = run("journal-unrecorded", synth, session)
    hand_result, hand_request = run("journal-handwritten", [*synth, {**shape, "sessionId": session}, hand], session)
    tokens = [*(f"{TAIL}{i:03d}" for i in range(4)), RESUME]
    for label, request in (("unrecorded", plain_request), ("handwritten", hand_request)):
        if not all(token in str(request["messages"]) for token in tokens):
            raise RuntimeError(f"{label} resume did not see all four synthetic conversation rows and next prompt")
    evidence = {
        "observed_vs_stripped": compare_requests(original_request, stripped_request),
        "unrecorded_vs_handwritten": compare_requests(plain_request, hand_request),
        "original": original_result, "stripped": stripped_result,
        "unrecorded": plain_result, "handwritten": hand_result, "handwritten_record": hand,
    }
    write_output(root / "journal.json", (json.dumps(evidence, indent=2) + "\n").encode())
    print(json.dumps(evidence), flush=True)
