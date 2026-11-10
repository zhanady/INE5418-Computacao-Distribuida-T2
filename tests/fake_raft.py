class FakeRaft:
    def __init__(self):
        self.log, self.term, self.applier = [], 1, None
    def propose(self, command):
        self.log.append({"index": len(self.log) + 1, "term": self.term, "command": command})
        return len(self.log), self.term
    def get_entry(self, index):
        return self.log[index - 1]
    def commit(self, index):
        self.applier.advance(index)