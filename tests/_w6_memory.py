"""Throwaway, never merged: what the test processes hold as a pass goes on (razzant/ouroboros#6040).

Every process of the outer pass writes one file into OUT. A worker writes its resident memory around each test and, at a
few counts, a census: garbage waiting for the collector, live objects by type, the captured output its items keep, the
module globals and caches that grew, and for a few sampled objects the chain of what holds them. The controller does the
same by the reports it received.
"""
import collections
import functools
import gc
import json
import os
import pathlib
import random
import sys
import threading
import time
import types

import pytest

OUT = pathlib.Path("/tmp/w6-memory")
PAGE = os.sysconf("SC_PAGE_SIZE")
WORKER_AT = (1, 4000, 8000, 11000)
CONTROLLER_AT = (2000, 60000, 130000)
CHAINS_AT = (11000, 200000)  # these unfreeze what collection froze, so each process does it once
CHAINS_FOR_SECONDS = 200.0


def rss():
    with open("/proc/self/statm", encoding="ascii") as f:
        return int(f.read().split()[1]) * PAGE


def named(kind):
    try:
        return f"{kind.__module__}.{kind.__qualname__}"
    except Exception:
        return repr(kind)[:80]


def text_size(values):
    return sum(len(v) for v in values if isinstance(v, (str, bytes)))


def fresh_peak():
    """Forget the resident peak so far, so that the next reading is one test's own."""
    try:
        with open("/proc/self/clear_refs", "w", encoding="ascii") as f:
            f.write("5")
    except OSError:
        pass


def peak():
    with open("/proc/self/status", encoding="ascii", errors="replace") as f:
        for line in f:
            if line.startswith("VmHWM:"):
                return int(line.split()[1])
    return 0


def key_of(found, value):  # apart, so that no closure of `holders` is itself a holder
    for key, held in list(found.items())[:20000]:
        if held is value:
            return key
    return None


def holders(target, mine, until):
    """One path of what holds ``target``, up to a module, a frame or eight steps."""
    chain, seen, at = [], {id(target)}, target
    while len(chain) < 9 and time.monotonic() < until:
        found = None
        for one in gc.get_referrers(at):
            if id(one) in seen or id(one) in mine or type(one) is types.FrameType:
                continue
            found = one
            if type(one) not in (list, tuple):
                break
        if found is None:
            chain.append("nothing tracked")
            break
        seen.add(id(found))
        if issubclass(type(found), dict):
            names = [k for k in list(found)[:400] if isinstance(k, str)]
            where = found.get("__name__") if "__spec__" in found else ""
            key = key_of(found, at)
            chain.append(f"module {where}[{key!r}]" if where else f"dict[{str(key)[:60]!r}] of {len(found)} {names[:5]}")
            if where:
                break
        elif type(found) is types.ModuleType:
            chain.append("module " + found.__name__)
            break
        elif type(found) in (list, tuple, set, frozenset, collections.deque):
            chain.append(f"{type(found).__name__} of {len(found)}")
        else:
            kept = getattr(type(found), "__dict__", {})
            label = found.__qualname__ if type(found) in (types.FunctionType, type) else (
                vars(found).get("_nodeid") or vars(found).get("nodeid") or "" if "__dict__" in kept else "")
            chain.append(named(type(found)) + (f" {str(label)[:80]}" if label else ""))
        at = found
    return " <- ".join(chain)


class Memory:
    def __init__(self, config):
        self.config = config
        self.worker = getattr(config, "workerinput", {}).get("workerid", "")
        OUT.mkdir(parents=True, exist_ok=True)
        self.file = open(OUT / f"{self.worker or 'main'}-{os.getpid()}.jsonl", "w", buffering=1 << 16, encoding="utf-8")
        self.count = self.reports = self.section_chars = 0
        self.before = 0
        self.items = []
        self.say(event="begin", argv=sys.argv[:4], ppid=os.getppid(), rss=rss())

    def say(self, **row):
        self.file.write(json.dumps({"t": round(time.time(), 2), **row}) + "\n")

    @pytest.hookimpl(trylast=True)
    def pytest_collection_finish(self, session):
        self.items = session.items
        self.say(event="collected", items=len(session.items), rss=rss())
        self.file.flush()

    @pytest.hookimpl(hookwrapper=True, tryfirst=True)
    def pytest_runtest_protocol(self, item, nextitem):
        self.count += 1
        if self.worker and self.count in WORKER_AT:
            self.census(self.count)
        fresh_peak()
        self.before = rss()
        yield
        now = rss()
        self.file.write(f'{{"n":{self.count},"t":{time.time():.1f},"b":{self.before >> 10},"a":{now >> 10},"p":{peak()},'
                        f'"id":{json.dumps(item.nodeid[:200])}}}\n')
        if self.count % 200 == 0:
            self.file.flush()

    @pytest.hookimpl(trylast=True)
    def pytest_runtest_logreport(self, report):
        if self.worker:
            return
        self.reports += 1
        self.section_chars += sum(len(content) for _, content in report.sections)
        if self.reports % 3000 == 0:
            self.say(event="controller", reports=self.reports, rss=rss(), section_chars=self.section_chars)
            self.file.flush()
        if self.reports in CONTROLLER_AT:
            self.census(self.reports)

    def pytest_sessionfinish(self, session):
        if self.count > 1000 or self.reports > 3000:
            self.say(event="finish", tests=self.count, reports=self.reports, rss=rss(), section_chars=self.section_chars)
        self.file.flush()

    def census(self, at):
        try:
            self._census(at)
        except Exception as error:  # a measurement never fails the pass
            self.say(event="census failed", at=at, error=f"{type(error).__name__}: {error}")
        self.file.flush()

    def _census(self, at):
        began, before = time.monotonic(), rss()
        waiting = sum(gc.get_count()), gc.isenabled(), [dict(s) for s in gc.get_stats()]
        freed = gc.collect()
        settled = rss()
        if at == 1:
            gc.unfreeze()
        everything = gc.get_objects()
        if at == 1:
            gc.freeze()
        kinds, sizes = collections.Counter(), collections.Counter()
        texts, text_kinds, counted = 0, collections.Counter(), 0
        rng = random.Random(at)
        for one in everything:
            kind = type(one)
            kinds[kind] += 1
            try:
                sizes[kind] += sys.getsizeof(one)
            except Exception:
                pass
        sampled = rng.sample(everything, min(len(everything), 300_000))
        scale = len(everything) / max(1, len(sampled))
        for one in sampled:  # strings and bytes are not tracked: count those a sampled object alone seems to hold
            for held in gc.get_referents(one):
                if type(held) in (str, bytes, bytearray) and sys.getrefcount(held) <= 4:
                    size = sys.getsizeof(held)
                    texts += size
                    text_kinds[type(one)] += size
                    counted += 1
        row = {"event": "census", "at": at, "rss_before": before, "rss_collected": settled, "freed": freed, "gc": waiting,
               "tracked": len(everything), "tracked_bytes": sum(sizes.values()), "text_bytes": int(texts * scale),
               "frozen": gc.get_freeze_count(), "threads": [t.name[:60] for t in threading.enumerate()][:40],
               "by_count": [[named(k), n, sizes[k]] for k, n in kinds.most_common(45)],
               "by_size": [[named(k), kinds[k], n] for k, n in sizes.most_common(25)],
               "text_by_holder": [[named(k), int(n * scale)] for k, n in text_kinds.most_common(15)]}
        row["globals"] = self._globals()
        row["caches"] = sorted(([str(getattr(o, "__module__", "")) + "." + str(getattr(o, "__qualname__", o)), o.cache_info().currsize] for o in everything
                                if type(o) is functools._lru_cache_wrapper and o.cache_info().currsize > 20),
                               key=lambda pair: -pair[1])[:40]
        row["pytest"] = self._pytest()
        if at not in CHAINS_AT:
            everything.clear()
            row["seconds"], row["rss_after"] = round(time.monotonic() - began, 1), rss()
            return self.say(**row)
        chosen = [k for k, _ in sizes.most_common(12)] + [k for k, _ in kinds.most_common(12)]
        wanted = dict.fromkeys(chosen, 0)
        picks = []
        for one in rng.sample(everything, min(len(everything), 400_000)):
            if type(one) in wanted and wanted[type(one)] < 5:
                wanted[type(one)] += 1
                picks.append(one)
        del sampled
        mine = {id(everything), id(picks), id(kinds), id(sizes), id(text_kinds), id(wanted), id(row), id(chosen)}
        everything.clear()
        gc.unfreeze()
        until, chains = time.monotonic() + CHAINS_FOR_SECONDS, []
        rng.shuffle(picks)
        for one in picks:
            if time.monotonic() > until:
                break
            chains.append([named(type(one)), holders(one, mine, until)])
        gc.freeze()
        row["chains"] = chains
        row["seconds"] = round(time.monotonic() - began, 1)
        row["rss_after"] = rss()
        self.say(**row)

    @staticmethod
    def _globals():
        found = []
        for name, module in list(sys.modules.items()):
            if not name.split(".")[0] in ("ouroboros", "supervisor", "tests", "server", "conftest", "scripts", "devtools", "logging"):
                continue
            for key, value in list(getattr(module, "__dict__", {}).items()):
                if isinstance(value, (dict, list, set, collections.deque)) and len(value) > 300 and key != "__builtins__":
                    found.append([f"{name}.{key}", type(value).__name__, len(value)])
        return sorted(found, key=lambda row: -row[2])[:40]

    def _pytest(self):
        facts = {}
        if self.items:
            kept = [item._report_sections for item in self.items if getattr(item, "_report_sections", None)]
            facts["items_with_output"] = len(kept)
            facts["output_chars"] = sum(len(content) for sections in kept for _, _, content in sections)
            facts["stash"] = sum(len(getattr(item.stash, "_storage", ())) for item in self.items)
            facts["with_funcargs"] = sum(1 for item in self.items if getattr(item, "funcargs", None))
        reporter = self.config.pluginmanager.get_plugin("terminalreporter")
        if reporter is not None:
            facts["stats"] = {key: len(value) for key, value in reporter.stats.items()}
            facts["stats_section_chars"] = sum(len(content) for value in reporter.stats.values() for one in value
                                               for _, content in getattr(one, "sections", ()) or ())
        evidence = self.config.pluginmanager.get_plugin("ci_safe_results")
        if evidence is not None:
            facts["evidence"] = {"rows": len(evidence.reports), "safe_text": len(evidence.safe_text),
                                 "safe_text_chars": text_size(evidence.safe_text) + text_size(evidence.safe_text.values())}
        return facts


def install(config):
    if not config.pluginmanager.has_plugin("w6-memory") and pathlib.Path("/proc/self/statm").exists():
        config.pluginmanager.register(Memory(config), "w6-memory")
