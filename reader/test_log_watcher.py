#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""S25/R1 — tests unitaires du reader local log_watcher.py (stdlib unittest, sans réseau).

Couvre : prédicats completion{} (S14/S19/S20), curseur monotone + gardes S18,
enveloppes contrat §4 champ par champ (liste blanche, pseudo-anonymat, fail-closed),
config (mode local pur), tail S13 (troncature/absence), état frais S6, watchdog S21a,
audit statique (0 import réseau, 0 API mémoire/input). La parité reader↔watcher
(4 sessions gelées + 105 probes) vit dans tools/.cache/s25_reader.py (probe d'acceptation).
"""
import ast
import contextlib
import io
import json
import sys
import tempfile
import threading
import time
import unittest
import uuid
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8", errors="replace")
READER_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(READER_DIR))
import log_watcher as lw  # noqa: E402

CANONICAL = READER_DIR.parent / "data" / "canonical_steps.json"


def quiet(fn, *a, **k):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(buf):
        r = fn(*a, **k)
    return r, buf.getvalue()


def ev(aid, level=10):
    return {"type": "area", "id": aid.lower(), "level": level}


def log_line(aid):
    return '2026/12/11 12:00:00 0 INFO Client [SCENE] Generating level 1 area "%s" with seed 1\n' % aid


class EngineCase(unittest.TestCase):
    """Base : engine sur temp dir, état installé FRAIS (unlink + save, contrat S20 fixtures)."""

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="s25_unit_"))
        self.eng = lw.LocalEngine(CANONICAL, self.tmp / "state.json",
                                  dry_run=True, no_level_splits=True)

    def disk_engine(self, **kw):
        return lw.LocalEngine(CANONICAL, self.tmp / "state.json", no_level_splits=True, **kw)

    def fresh_st(self, act="A1", step=0, **kw):
        st = self.eng.new_state()
        st["position"] = {"act": act, "step": step}
        st["timing"] = {"active_s": 0.0, "running_since": None, "per_act_s": {}}
        st.update(kw)
        return st

    def install(self, st):
        self.eng.state_file.unlink(missing_ok=True)
        self.eng.save_json(st)
        return st

    def fire(self, st, e, last=None):
        return quiet(self.eng.handle_event, e, st, last if last is not None else {})


class TestPredicates(EngineCase):
    def test_do_then_exit_trigger_and_exit(self):
        st = self.fresh_st(step=0)  # a1-s1 do_then_exit, zone g1_1, cible g1_town
        done, _ = self.fire(st, ev("g1_1"))
        self.assertFalse(done)
        self.assertEqual(st["position"]["step"], 0)
        self.assertIn("a1-s1", st["watcher"]["triggered"])
        self.fire(st, ev("g1_1"), {})  # re-entrée : aucune avance
        self.assertEqual(st["position"]["step"], 0)
        done, _ = self.fire(st, ev("g1_town"))
        self.assertFalse(done)
        self.assertEqual(st["position"]["step"], 1)
        self.assertEqual(st["completion_status"]["a1-s1"]["state"], "traversed")  # kill non confirmé
        self.assertEqual(st["completion_status"]["a1-s1"]["pending"], ["kill:the_bloated_miller"])

    def test_exit_without_trigger_blocked(self):
        st = self.fresh_st(step=0)
        self.fire(st, ev("g1_town"))
        self.assertEqual(st["position"]["step"], 0)

    def test_requires_confirmed_completed(self):
        st = self.fresh_st(step=0, tasks_confirmed={"kill:the_bloated_miller": True})
        self.fire(st, ev("g1_1"))
        self.fire(st, ev("g1_town"))
        cs = st["completion_status"]["a1-s1"]
        self.assertEqual(cs["state"], "completed")
        self.assertEqual(cs["pending"], [])

    def test_reach_enter_target(self):
        # a1-s2 (town, do_then_exit cible g1_2) puis a1-s3 reach ? on teste une étape reach déclarée
        flat = [s for a in self.eng.cps["acts"] for s in a["steps"]]
        reach = next(s for s in flat if s["completion"]["type"] == "reach")
        ai = next(i for i, a in enumerate(self.eng.cps["acts"]) if reach in a["steps"])
        si = self.eng.cps["acts"][ai]["steps"].index(reach)
        st = self.fresh_st(act=f"A{ai+1}", step=si)
        self.fire(st, ev(reach["area_id"]))  # zone de départ : aucune avance
        self.assertEqual(st["position"]["step"], si)
        self.fire(st, ev(reach["completion"]["zone_cible"]))
        self.assertEqual(st["position"]["step"], si + 1)

    def test_transition_chain_and_run_finish(self):
        st = self.fresh_st(act="A1", step=28)  # a1-s29 act_transition, cible g2_1
        self.fire(st, ev("g2_1"))
        self.assertEqual(st["position"], {"act": "A2", "step": 0})
        self.assertIn("a2-s1", st["watcher"]["triggered"])  # chaînage S14
        st2 = self.fresh_st(act="A4", step=23)  # a4-s24 run_finish, cible p2_town
        done, _ = self.fire(st2, ev("p2_town"))
        self.assertTrue(done)
        self.assertTrue(st2["run"]["finished_at"])
        self.assertEqual(st2["position"], {"act": "A4", "step": 23})

    def test_wrong_zone_no_advance(self):
        st = self.fresh_st(step=0)
        self.fire(st, ev("g2_1"))
        self.assertEqual(st["position"]["step"], 0)

    def test_debounce_same_zone(self):
        eng = self.disk_engine(debounce=5.0)
        st = self.install(self.fresh_st(step=0))
        last = {}
        quiet(eng.handle_event, ev("g1_1"), st, last)
        t1 = last["t"]
        quiet(eng.handle_event, ev("g1_1"), st, last)
        self.assertEqual(last["t"], t1)  # doublon ignoré, pas de re-stamp


class TestCursorGuards(EngineCase):
    def test_advance_plus_one_no_journal(self):
        st = self.install(self.fresh_st(step=0))
        r = self.eng.advance(st, {"act": "A1", "step": 1}, actor="auto+1")
        self.assertTrue(r["moved"])
        self.assertFalse(st.get("journal"))

    def test_manual_jump_journaled(self):
        st = self.install(self.fresh_st(step=0))
        self.eng.advance(st, {"act": "A1", "step": 5}, actor="site", reason="saut manuel")
        j = st["journal"][-1]
        self.assertEqual((j["from"]["step"], j["to"]["step"], j["actor"]), (0, 5, "site"))

    def test_backward_refused_journaled(self):
        st = self.install(self.fresh_st(step=5))
        r = self.eng.advance(st, {"act": "A1", "step": 2}, actor="site")
        self.assertEqual(r["refused"], "backward")
        self.assertEqual(st["position"]["step"], 5)
        self.assertIn("recul refusé", st["journal"][-1]["reason"])

    def test_finished_not_resurrectable(self):
        st = self.install(self.fresh_st(step=3))
        st["run"]["finished_at"] = lw.iso(lw.now())
        r = self.eng.advance(st, {"act": "A1", "step": 4})
        self.assertEqual(r["refused"], "finished")

    def test_reset_explicit_allowed(self):
        st = self.install(self.fresh_st(step=5))
        self.eng.advance(st, {"act": "A1", "step": 0}, actor="reader:new", reset=True)
        self.assertEqual(st["position"]["step"], 0)
        self.assertIn("reset explicite", st["journal"][-1]["reason"])

    def test_guard_stale_writer(self):
        st = self.install(self.fresh_st(step=5))
        stale = json.loads(json.dumps(st))
        stale["position"] = {"act": "A1", "step": 2}
        self.eng.save_json(stale)
        disk = self.eng.load_state()
        self.assertEqual(disk["position"]["step"], 5)  # recul refusé, disque conservé
        self.assertIn("recul refusé", disk["journal"][-1]["reason"])

    def test_guard_finished_at_restored(self):
        st = self.install(self.fresh_st(step=3))
        st["run"]["finished_at"] = lw.iso(lw.now())
        self.eng.save_json(st)
        stale = json.loads(json.dumps(st))
        stale["run"]["finished_at"] = None
        self.eng.save_json(stale)
        disk = self.eng.load_state()
        self.assertTrue(disk["run"]["finished_at"])
        self.assertIn("résurrection refusée", disk["journal"][-1]["reason"])

    def test_guard_splits_journal_never_reduced(self):
        st = self.install(self.fresh_st(step=3))
        st["step_splits"] = [{"key": "a1-s1", "segment_ms": 1000, "cumulative_ms": 1000}]
        self.eng.advance(st, {"act": "A1", "step": 5}, actor="site", reason="saut manuel")
        self.eng.save_json(st)
        stale = json.loads(json.dumps(st))
        stale["step_splits"] = []
        stale["journal"] = []
        self.eng.save_json(stale)
        disk = self.eng.load_state()
        self.assertEqual(len(disk["step_splits"]), 1)
        self.assertGreaterEqual(len(disk["journal"]), 1)

    def test_triggered_purge_and_reseed(self):
        st = self.install(self.fresh_st(step=9))  # a1-s10 do_then_exit zone g1_7
        st["watcher"] = {"triggered": {"a1-s10": {"at": None, "area": "g1_7"}},
                         "last_area": {"id": "g1_7", "name": "x", "level": 9, "wall": lw.iso(lw.now())}}
        self.eng.save_json(st)
        st = self.eng.load_state()
        self.eng.advance(st, {"act": "A1", "step": 11}, actor="site", reason="saut manuel")
        self.eng.save_json(st)
        tm = self.eng.load_state()["watcher"]["triggered"]
        self.assertEqual(set(tm), {"a1-s12"})  # purge + re-seed zone propre (P5)

    def test_legacy_string_slot_migrated(self):
        w = {"triggered": "a1-s3"}
        tm = lw._triggered_map(w)
        self.assertEqual(set(tm), {"a1-s3"})
        self.assertEqual(tm["a1-s3"]["via"], "legacy-slot")


class TestEnvelope(EngineCase):
    def test_whitelist_field_by_field(self):
        st = self.fresh_st(step=0)
        st["timing"] = {"active_s": 142.5, "running_since": None, "per_act_s": {}}
        env = self.eng._emit_zone(st, "g1_2")
        self.assertEqual(tuple(env), lw.EVENT_FIELDS)  # liste blanche exhaustive, ordre inclus
        self.assertEqual(env["schema_version"], 1)
        self.assertEqual(uuid.UUID(env["event_id"]).version, 4)
        self.assertEqual(uuid.UUID(env["run_id"]).version, 4)
        self.assertNotEqual(env["run_id"], st["run"]["run_id"])  # pseudo-anonyme ≠ run_id local
        self.assertEqual(env["event"], "ZONE_ENTERED")
        self.assertEqual(env["zone_slug"], "clearfell")  # slug canonical, jamais l'id brut
        self.assertEqual(env["act"], 1)
        self.assertEqual(env["elapsed_ms"], 142500)  # relatif au run, pas d'horodatage absolu
        self.assertIsInstance(env["elapsed_ms"], int)

    def test_run_id_stable_per_run_changes_across_runs(self):
        st = self.fresh_st(step=0)
        e1 = self.eng._emit_zone(st, "g1_1")
        e2 = self.eng._emit_zone(st, "g1_2")
        self.assertEqual(e1["run_id"], e2["run_id"])
        self.assertNotEqual(e1["event_id"], e2["event_id"])  # idempotence par event_id
        st2 = self.fresh_st(step=0)  # nouveau run_id local
        e3 = self.eng._emit_zone(st2, "g1_1")
        self.assertNotEqual(e3["run_id"], e1["run_id"])

    def test_unknown_zone_fail_closed(self):
        st = self.fresh_st(step=0)
        self.assertIsNone(self.eng._emit_zone(st, "zone_inconnue_xyz"))
        self.assertEqual(len(self.eng.outbox), 0)

    def test_guard_disabled_fail_closed(self):
        eng = lw.LocalEngine(CANONICAL, self.tmp / "s2.json", send_only_zone_slugs=False)
        self.assertIsNone(eng._emit_zone(eng.new_state(), "g1_2"))
        self.assertEqual(len(eng.outbox), 0)

    def test_raw_lines_never_leak(self):
        st = self.fresh_st(step=0)
        raw = [
            '2026/12/11 12:00:00 0 INFO Client [CHAT] #PseudoJoueur: mon mot de passe est hunter2',
            r'2026/12/11 12:00:00 0 INFO Client [SYSTEM] C:\Users\JeanDupont\Documents\prive.txt',
            '2026/12/11 12:00:00 0 INFO Client [WHISPER] @PseudoJoueur: salut',
        ]
        for line in raw:
            self.assertIsNone(lw.parse_line(line))  # filtrage 100 % local
        self.fire(st, ev("g1_2"))
        blob = json.dumps(list(self.eng.outbox), ensure_ascii=False)
        for needle in ("PseudoJoueur", "JeanDupont", "hunter2", "C:\\", "CHAT", "WHISPER", "Generating"):
            self.assertNotIn(needle, blob)

    def test_outbox_file_persistence(self):
        eng = lw.LocalEngine(CANONICAL, self.tmp / "s3.json", outbox_file=self.tmp / "outbox.jsonl")
        st = eng.new_state()
        quiet(eng.handle_event, ev("g1_1"), st, {})
        quiet(eng.handle_event, ev("g1_town"), st, {})
        lines = (self.tmp / "outbox.jsonl").read_text(encoding="utf-8").splitlines()
        self.assertEqual(len(lines), len(eng.outbox))
        for ln, env in zip(lines, eng.outbox):
            self.assertEqual(json.loads(ln), env)


class TestConfig(unittest.TestCase):
    def test_example_contract(self):
        cfg = json.loads((READER_DIR / "config.example.json").read_text(encoding="utf-8"))
        self.assertEqual(cfg["mode"], "local")
        self.assertEqual(cfg["api_base_url"], "")  # R1 : vide, aucun envoi
        self.assertEqual(cfg["device_token"], "")
        self.assertTrue(cfg["send_only_zone_slugs"])
        self.assertIn("client_txt", cfg)
        self.assertIn("consent", cfg)  # emplacement consentement R4
        self.assertIsNone(cfg["consent"]["consent_version"])
        self.assertFalse(cfg["consent"]["accepted"])

    def test_load_config_resolves_paths(self):
        cfg = lw.load_config(READER_DIR / "config.example.json")
        self.assertTrue(Path(cfg["steps_file"]).is_file())
        self.assertTrue(Path(cfg["state_file"]).is_absolute())

    def test_mode_online_refused(self):
        tmp = Path(tempfile.mkdtemp(prefix="s25_cfg_"))
        p = tmp / "config.json"
        p.write_text(json.dumps({"mode": "online"}), encoding="utf-8")
        with self.assertRaises(SystemExit):
            lw.load_config(p)

    def test_defaults_when_missing(self):
        tmp = Path(tempfile.mkdtemp(prefix="s25_cfg_"))
        cfg = lw.load_config(tmp / "absent.json")
        self.assertEqual(cfg["mode"], "local")
        self.assertTrue(cfg["send_only_zone_slugs"])


class TestFreshState(EngineCase):
    def test_absent_ignored_never_recreated(self):
        eng = self.disk_engine()
        eng.state_file.unlink(missing_ok=True)
        r, err = quiet(eng.handle_event_fresh, ev("g1_1"))
        self.assertEqual(r, "absent")
        self.assertFalse(eng.state_file.exists())
        self.assertIn("aucune recréation", err)

    def test_finished_stops(self):
        eng = self.disk_engine()
        st = self.fresh_st(step=3)
        st["run"]["finished_at"] = lw.iso(lw.now())
        self.install(st)
        r, _ = quiet(eng.handle_event_fresh, ev("g1_1"))
        self.assertEqual(r, "finished")

    def test_external_timing_preserved(self):
        eng = self.disk_engine()
        st = self.fresh_st(step=0)
        st["timing"] = {"active_s": 754.0, "running_since": None, "per_act_s": {"A1": 754.0}}
        self.install(st)
        rid = st["run"]["run_id"]
        quiet(eng.handle_event_fresh, ev("g1_1"))  # entrée propre zone = trigger seul
        disk = eng.load_state()
        self.assertEqual(disk["timing"]["active_s"], 754.0)  # pause respectée (S6)
        self.assertIsNone(disk["timing"]["running_since"])
        self.assertEqual(disk["run"]["run_id"], rid)

    def test_exception_journaled_event_skipped(self):
        eng = self.disk_engine()
        self.install(self.fresh_st(step=0))

        def boom(*a, **k):
            raise RuntimeError("injecté S25")

        orig = eng.handle_event
        eng.handle_event = boom
        try:
            r, err = quiet(eng.handle_event_fresh, ev("g1_1"))
        finally:
            eng.handle_event = orig
        self.assertEqual(r, "ok")  # événement sauté, tail survivant
        self.assertIn("SAUTÉ", err)
        self.assertIn("injecté S25", err)


class TailCase(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="s25_tail_"))
        self.log = self.tmp / "client_test.txt"
        self.eng = lw.LocalEngine(CANONICAL, self.tmp / "state.json", no_level_splits=True, debounce=0.0)
        st = self.eng.new_state()
        self.eng.state_file.unlink(missing_ok=True)
        self.eng.save_json(st)
        self.stop = threading.Event()
        self.out, self.err = io.StringIO(), io.StringIO()

    def append(self, text):
        with self.log.open("a", encoding="utf-8") as f:
            f.write(text)

    def wait_zone(self, aid, timeout=8.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            st = self.eng.load_state() or {}
            if (st.get("watcher") or {}).get("last_area", {}).get("id") == aid:
                return True
            time.sleep(0.05)
        return False

    def start_thread(self):
        t = threading.Thread(target=lw.tail_loop, args=(self.eng, self.log, 0.05, self.stop), daemon=True)
        t.start()
        time.sleep(0.15)
        return t


class TestTail(TailCase):
    def test_truncation_absent_recreate_finished(self):
        self.log.write_text("2026/12/11 11:00:00 0 INFO Client [STARTUP] LOG FILE OPENING\n", encoding="utf-8")
        with contextlib.redirect_stdout(self.out), contextlib.redirect_stderr(self.err):
            t = self.start_thread()
            self.append(log_line("g1_1"))
            ok_a = self.wait_zone("g1_1")
            with self.log.open("w", encoding="utf-8") as f:  # troncature (même identité)
                f.truncate(0)
            self.append(log_line("g1_town"))
            ok_b = self.wait_zone("g1_town")
            self.log.unlink()  # absent puis recréé
            time.sleep(0.4)
            alive_absent = t.is_alive() and not self.stop.is_set()
            self.log.write_text("2026/12/11 12:30:00 0 INFO Client [STARTUP] LOG FILE OPENING\n"
                                + log_line("g1_2"), encoding="utf-8")
            ok_c = self.wait_zone("g1_2", timeout=10.0)  # retry ~2 s + rattrapage
            time.sleep(0.3)  # le générateur re-seek à la fin après le yield de rattrapage (comme le watcher)
            self.append(log_line("g1_4"))
            ok_d = self.wait_zone("g1_4")
            st = self.eng.load_state()  # run finie -> arrêt propre (S6)
            st["run"]["finished_at"] = lw.iso(lw.now())
            self.eng.state_file.unlink(missing_ok=True)
            self.eng.save_json(st)
            self.append(log_line("g1_5"))
            deadline = time.time() + 5
            while time.time() < deadline and not self.stop.is_set():
                time.sleep(0.05)
            stopped = self.stop.is_set()
            t.join(timeout=2)
        self.assertTrue(ok_a)
        self.assertTrue(ok_b)
        self.assertIn("troncature", self.out.getvalue())
        self.assertTrue(alive_absent)
        self.assertIn("absent", self.err.getvalue())
        self.assertTrue(ok_c)
        self.assertTrue(ok_d)
        self.assertTrue(stopped)
        self.assertFalse(t.is_alive())


class TestWatchdog(TailCase):
    def test_injected_exception_survival_journal(self):
        self.log.write_text("2026/12/11 11:00:00 0 INFO Client [STARTUP] LOG FILE OPENING\n", encoding="utf-8")
        orig_parse = lw.parse_line

        def boom_parse(line):
            if "S25BOOM" in line:
                raise RuntimeError("exception injectée S25")
            return orig_parse(line)

        with contextlib.redirect_stdout(self.out), contextlib.redirect_stderr(self.err):
            t = self.start_thread()
            self.append(log_line("g1_1"))
            ok_a = self.wait_zone("g1_1")
            lw.parse_line = boom_parse
            try:
                self.append("2026/12/11 12:00:00 S25BOOM\n")
                self.append(log_line("g1_town"))
                ok_b = self.wait_zone("g1_town", timeout=8.0)  # backoff 1 s + rattrapage
                alive = t.is_alive() and not self.stop.is_set()
                time.sleep(0.3)  # laisse le générateur relancé re-seek à la fin (comme le watcher)
                self.append(log_line("g1_2"))
                ok_c = self.wait_zone("g1_2")  # backoff reset sur ligne traitée
            finally:
                lw.parse_line = orig_parse
                self.stop.set()
                t.join(timeout=3)
        self.assertTrue(ok_a)
        self.assertTrue(ok_b)
        self.assertTrue(alive)
        self.assertTrue(ok_c)
        err = self.err.getvalue()
        self.assertIn("tail interrompu par exception", err)
        self.assertIn("exception injectée S25", err)
        self.assertIn("relance du tail", err)


class TestStaticAudit(unittest.TestCase):
    def test_no_network_import_executed(self):
        src = (READER_DIR / "log_watcher.py").read_text(encoding="utf-8")
        tree = ast.parse(src)
        allowed = {"argparse", "json", "os", "re", "sys", "threading", "time", "traceback",
                   "uuid", "collections", "contextlib", "datetime", "pathlib", "typing",
                   "ctypes", "msvcrt", "fcntl", "__future__"}
        mods = set()
        for node in ast.walk(tree):  # imports module ET imbriqués (exécutés)
            if isinstance(node, ast.Import):
                mods.update(a.name.split(".")[0] for a in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                mods.add(node.module.split(".")[0])
        self.assertTrue(mods <= allowed, mods - allowed)

    def test_no_memory_input_api_no_credential(self):
        src = (READER_DIR / "log_watcher.py").read_text(encoding="utf-8").lower()
        for tok in ("readprocessmemory", "writeprocessmemory", "openprocess", "virtualalloc",
                    "pymem", "sendinput", "pyautogui", "keybd_event", "mouse_event",
                    "win32api", "win32process", "win32con", "password", "passwd",
                    "api_key", "secret"):
            self.assertNotIn(tok, src, tok)
        # Aucune dépendance workspace : prouvé par l'AST (test_no_network_import_executed,
        # allowed sans campaign_*) ; les docstrings gardent l'attribution de la source extraite.

    def test_windll_only_createfilew(self):
        src = (READER_DIR / "log_watcher.py").read_text(encoding="utf-8")
        import re as _re
        uses = _re.findall(r"windll\.(\w+)\.(\w+)", src)
        self.assertEqual(set(uses), {("kernel32", "CreateFileW")})


if __name__ == "__main__":
    unittest.main(verbosity=2)