class Module:
    def get(self, key, default=None): return getattr(self, "_fake_db", {}).get(key, default)
    def set(self, key, value):
        if not hasattr(self, "_fake_db"): self._fake_db = {}
        self._fake_db[key] = value
def tds(c): return c
def watcher(*a, **k): return lambda f: f
class ModuleConfig(dict):
    # Like Hikka's: the dict holds ConfigValue objects, only [] unwraps them (dict.get does not).
    def __init__(self, *vals):
        super().__init__({v.name: v for v in vals})
    def __getitem__(self, k): return dict.__getitem__(self, k).value
    def __setitem__(self, k, v): dict.__getitem__(self, k).value = v
    def update(self, d=(), **kw):
        for k, v in dict(d, **kw).items(): self[k] = v
class ConfigValue:
    def __init__(self, name, default, doc="", validator=None): self.name, self.default, self.value = name, default, default
class validators:
    String = Hidden = Boolean = Series = Integer = MultiChoice = Choice = staticmethod(lambda *a, **k: None)
