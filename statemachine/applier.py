import asyncio
import logging
import threading

log = logging.getLogger("applier")

class Applier:
    def __init__(self, get_entry, state_machine, keep_results=1000):
        self._get_entry = get_entry
        self.sm = state_machine
        self.last_applied = 0
        self._results = {} #index -> (term, result)
        self._keep = keep_results
        self._cond = threading.Condition()

    def advance(self, commit_index):
        with self._cond:
            while self.last_applied < commit_index:
                idx = self.last_applied + 1
                entry = self._get_entry(idx)
                assert entry["index"] == idx, f"get_entry({idx}) devolveu {entry['index']}"
                try:
                    result = self.sm.apply(entry["command"])
                except Exception as e: 
                    result = {"error": f"erro interno: {e}"}
                self.last_applied = idx
                self._results[idx] = (entry["term"], result)
                self._results.pop(idx - self._keep, None) # limita a memoria
                log.debug("aplicado idx=%d term=%d cmd=%s -> %s", idx, entry["term"], entry["command"], result)
            self._cond.notify_all()

    def wait(self, index, term, timeout=5.0):
        with self._cond:
            ok = self._cond.wait_for(lambda: self.last_applied >= index, timeout)
            if not ok:
                return {"error": "timeout esperando commit"}
            got = self._results.get(index)
            if got is None:
                return {"error": "resultado ja descartado"}
            applied_term, result = got
            if applied_term != term:
                return {"error": "entrada sobrescrita por outro lider, tente de novo"}
            return result

    # Versão para usar dentro do asyncio: wait() bloqueia a thread, e como o
    # Raft roda no event loop, por isso a espera vai
    # para uma thread do executor e o event loop continua livre.
    async def wait_async(self, index, term, timeout=5.0):
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, self.wait, index, term, timeout)
