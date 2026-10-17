#!/usr/bin/env python3
"""Pi RPC stand-in: confirm session admission through the module's HTTP bridge and
fetch system-notice bytes by delivery ID before storing them in history.
"""
import json
import os
import sys
import urllib.request
import uuid
from pathlib import Path

if sys.argv[1:] == ["--version"]:
    print("1.1.0")
    raise SystemExit(0)
argv = sys.argv[1:]
sid = argv[argv.index("--session-id")+1]
fd = int(os.environ["THALAMUS_BRIDGE_TOKEN_FD"])
token = os.read(fd,512).decode().strip()
os.close(fd)
root = Path(os.environ["HOME"]).parent
captured = {"argv":argv,"cwd":os.getcwd(),"agent":os.environ["PI_CODING_AGENT_DIR"],"token_in_env":os.environ.get("THALAMUS_BRIDGE_TOKEN"),"mc_host_runner":os.environ.get("THALAMUS_MAGIC_CONTEXT_HOST_RUNNER")}
(root / "captured.json").write_text(json.dumps(captured))
options = json.loads(Path(__file__).with_name("options.json").read_text())
entries = []

def bridge(path, body):
    body = {"protocol_version":2,"request_id":str(uuid.uuid4()),"session_id":sid,**body}
    request = urllib.request.Request(os.environ["THALAMUS_BRIDGE_URL"]+path,data=json.dumps(body).encode(),headers={"Authorization":"Bearer "+token,"Content-Type":"application/json"})
    with urllib.request.urlopen(request,timeout=1) as response:
        return json.load(response)

if options.get("bridge",True):
    admission = bridge("/bridge/v2/admit",{"plugin_version":"0.1.0","pi_version":"1.1.0","capabilities":{"model_send_gate":True,"dispatch_fence":True,"tool_gate":True,"observe_hooks":["pi.session_start","pi.message_end","pi.turn_end","pi.agent_settled","pi.tool_result","pi.session_shutdown"],"history_transform":False,"magic_context":False,"native_tools":False,"compaction_veto":bool(captured["mc_host_runner"])}})
    # With Magic Context owning history the module hands out its binding and waits for the
    # extension's ready report; this stand-in reports ready without loading an adapter.
    if admission["decision"] == "prepare":
        captured["magic_context"] = admission["magic_context"]
        (root / "captured.json").write_text(json.dumps(captured))
        admission = bridge("/bridge/v2/magic-context/ready",{"ready":True,"last_failure":None})
    assert admission["decision"] == "allow", admission

for line in sys.stdin:
    command = json.loads(line)
    kind = command["type"]
    data = {}
    if kind == "get_state":
        data = {"sessionId":sid,"isStreaming":False,"steeringMessages":[],"followUpMessages":[]}
    elif kind == "get_entries":
        since = command.get("since")
        offset = next((i+1 for i,e in enumerate(entries) if e["id"]==since),0) if since else 0
        data = {"entries":entries[offset:],"leafId":entries[-1]["id"] if entries else None}
    elif kind == "prompt":
        text = command["message"]
        step = str(uuid.uuid4())
        assert bridge("/bridge/v2/hook",{"hook":"pi.context","payload":{"step_id":step,"leaf_id":entries[-1]["id"] if entries else None,"message_count":len(entries)+1}})["decision"] == "allow"
        assert bridge("/bridge/v2/hook",{"hook":"pi.before_provider_request","payload":{"step_id":step,"provider":"probe","api":"openai-completions","model":"probe"}})["decision"] == "allow"
        entry = {"id":"entry_%d" % len(entries),"parentId":entries[-1]["id"] if entries else None,"type":"message","message":{"role":"user","content":text}}
        if text.startswith("/thalamus-notice "):
            delivery = text.split(" ",1)[1]
            notice = bridge("/bridge/v2/notice",{"delivery_id":delivery})
            assert notice["decision"] == "allow", notice
            entry.update(type="custom_message",customType="thalamus-notice",content=notice["notice"]["content"],details={"delivery_id":delivery})
            data = {"disposition":"handled"}
        else:
            data = {"disposition":"started"}
        entries.append(entry)
    elif kind == "clear_queue":
        data = {"steering":[],"followUp":[]}
    print(json.dumps({"type":"response","id":command["id"],"command":kind,"success":True,"data":data}),flush=True)
