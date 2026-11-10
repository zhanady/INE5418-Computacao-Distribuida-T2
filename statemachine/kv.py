import copy

class KVStateMachine:
    def __init__(self):
        self.data = {}
        self.sessions = {} #client_id -> {"seq": int, "result": dic}

    def apply(self, command): 
        if not isinstance(command, dict):
            return {"error": "comando deve ser um dic"}

        client_id = command.get("client_id")
        seq = command.get("seq")
        tem_sessao = client_id is not None and type(seq) is int

        # deduplicacao: o mesmo pedido nao eh executado 2x
        if tem_sessao and client_id in self.sessions:
            s = self.sessions[client_id]
            if seq == s["seq"]:
                return copy.deepcopy(s["result"]) ## reenvio: devolve o resultado guardado
            if seq < s["seq"]:
                return {"error": "pedido antigo (seq ja processado)"}

        result = self._execute(command)

        if tem_sessao:
            self.sessions[client_id] = {"seq": seq, "result": copy.deepcopy(result)}
        return result

    def _execute(self, c):
        op, key = c.get("op"), c.get("key")
        if not isinstance(key, str):
            return {"error": "key ausente ou invalida"}

        if op == "set":
            if "value" not in c:
                return {"error": "set precisa de value"}
            self.data[key] = copy.deepcopy(c["value"])
            return {"ok": True}
        
        if op == "get":
            return {"ok": True, "value": copy.deepcopy(self.data.get(key))}
        if op == "delete":
            existed = key in self.data
            self.data.pop(key, None)
            return {"ok": True, "deleted": existed}
        
        if op == "incr":
            delta = c.get("value", 1)
            atual = self.data.get(key, 0)
            if type(delta) is not int or type(atual) is not int:
                return {"error": "incr exige inteiros"}
            self.data[key] = atual + delta
            return {"ok": True, "value": self.data[key]}
        
        if op == "cas":
            if "expected" not in c or "value" not in c:
                return {"error": "cas precisa de expected e value"}
            atual = self.data.get(key)
            if atual == c["expected"]:
                self.data[key] = copy.deepcopy(c["value"])
                return {"ok": True, "swapped": True}
            return {"ok": True, "swapped": False, "value": copy.deepcopy(atual)}

        return {"error": f"op desconhecida: {op!r}"}

    def snapshot(self):
        return copy.deepcopy(self.data)