import threading
from statemachine.kv import KVStateMachine
from statemachine.applier import Applier
from tests.fake_raft import FakeRaft

def setup():
    r = FakeRaft()
    r.applier = Applier(r.get_entry, KVStateMachine())
    return r

def test_wait_recebe_resultado():
    r = setup()
    idx, term = r.propose({"op": "set", "key": "x", "value": 1})
    threading.Timer(0.1, r.commit, args=[idx]).start()   # commit chega depois
    assert r.applier.wait(idx, term) == {"ok": True}

def test_advance_idempotente():
    r = setup()
    r.propose({"op": "incr", "key": "x"})
    r.commit(1); r.commit(1)
    assert r.applier.sm.snapshot() == {"x": 1}

def test_entrada_sobrescrita():
    r = setup()
    idx, term = r.propose({"op": "set", "key": "x", "value": 1})
    r.log[0] = {"index": 1, "term": 2, "command": {"op": "set", "key": "x", "value": 99}}
    r.commit(1)
    assert "error" in r.applier.wait(idx, term)

def test_timeout():
    r = setup()
    idx, term = r.propose({"op": "get", "key": "x"})
    assert "timeout" in r.applier.wait(idx, term, timeout=0.1)["error"]