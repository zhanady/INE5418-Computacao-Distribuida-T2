# python -m pytest tests/ -v

from statemachine.kv import KVStateMachine

def test_basico():
    sm = KVStateMachine()
    assert sm.apply({"op": "set", "key": "x", "value": 5}) == {"ok": True}
    assert sm.apply({"op": "incr", "key": "x", "value": 2})["value"] == 7
    assert sm.apply({"op": "get", "key": "x"})["value"] == 7

def test_dedup():
    sm = KVStateMachine()
    cmd = {"op": "incr", "key": "x", "client_id": "c1", "seq": 1}
    sm.apply(cmd); sm.apply(cmd)              # reenvio
    assert sm.snapshot()["x"] == 1            # executou só uma vez

def test_invalido_nao_lanca():
    sm = KVStateMachine()
    assert "error" in sm.apply({"op": "voar", "key": "x"})
    assert "error" in sm.apply("lixo")

def test_determinismo():
    cmds = [{"op": "set", "key": "a", "value": 1},
            {"op": "incr", "key": "a"},
            {"op": "cas", "key": "a", "expected": 2, "value": 10}]
    a, b = KVStateMachine(), KVStateMachine()
    for c in cmds: a.apply(c); b.apply(c)
    assert a.snapshot() == b.snapshot() == {"a": 10}