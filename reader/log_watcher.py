#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""FasterExile — reader local autonome (R1 : MODE LOCAL PUR, SANS ENVOI).

Extraction standalone du cœur de scripts/campaign_watcher.py (S25/R1, spec
RELEASE_BLUEPRINT.md §5.1 + INTEGRATION_TECHNIQUE.md §§2,4,10,11). Stdlib Python
uniquement ; AUCUN import réseau (audit AST : stdlib fichier/état seulement) : ce
lecteur ne peut physiquement rien envoyer. Lecture seule de Client.txt (ToS GGG) : aucune lecture
mémoire du process jeu, aucune injection, aucune simulation d'inputs.

Moteur extrait à l'identique (loi I1-I5, refonte S18-S22) :
  - S13 : tail robuste rotation/recréation/troncature (CreateFileW FILE_SHARE_DELETE,
    identité os.stat dev/ino/ctime, tell() > taille, rattrapage dernière ligne zone 16 Mo) ;
  - S21a : watchdog tail (traceback journalisée + relance backoff 1→30 s) + journal
    stdout/stderr UTF-8 horodaté (pythonw perd stderr) + exception par événement sautée ;
  - S6 : état frais rechargé avant CHAQUE événement (absent = ignoré, jamais recréé ;
    run terminée = arrêt propre) ;
  - S18 : curseur monotone, écrivain unique advance() sous verrou partagé + garde
    (recul refusé, finished_at non effaçable, splits/journal jamais réduits) ;
    journal[] {ts, from, to, reason, actor} = tout mouvement non +1 (source skipped_manual) ;
  - S19/S14 : prédicats completion{} DÉCLARÉS en data (canonical_steps.json) — entrée
    propre zone = déclenche, sortie vers zone_cible = valide, requires non confirmés
    = traversée (P3) ; AUCUN parse d'objectif ;
  - S20 : triggered = MAP par étape purgée à toute écriture de position, re-seed si
    dernière zone = zone propre de l'étape courante.

Filtrage 100 % local : seules les enveloppes contrat §4 (liste blanche exhaustive
EVENT_FIELDS) partent en queue locale (mémoire + outbox_file optionnel). Ne sortent
JAMAIS : lignes brutes, chemins Windows, pseudo en jeu, nom de compte. L'envoi
réseau est le sprint R2 (hors périmètre R1) ; le consentement est R4.

Usage :
    python log_watcher.py [--config config.json] [--client-txt "D:\\PoE 2\\logs\\Client.txt"]
    python log_watcher.py --replay <log.txt> [--dry-run] [--speed 0.05]
    python log_watcher.py --new-run          (reset explicite tracé au journal)
Données : canonical_steps.json (index 0.5.5, 105 étapes Actes 1-4 ; resync 1.0
obligatoire après patch notes — INTEGRATION_TECHNIQUE §13).
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import threading
import time
import traceback
import uuid
from collections import deque
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

READER_DIR = Path(__file__).resolve().parent
PATCH = "0.5.5"
SCHEMA_VERSION = 1
# Contrat §4 (INTEGRATION_TECHNIQUE) : liste blanche EXHAUSTIVE de champs sortants.
EVENT_FIELDS = ("schema_version", "event_id", "run_id", "event", "zone_slug", "act", "elapsed_ms")
SCOPE_ACTS14 = ("A1", "A2", "A3", "A4")
ACT_MAP_ACT = {"A1": 1, "A2": 2, "A3": 3, "A4": 4, "I1": 5, "I2": 6, "I3": 7, "EPILOG": 7, "END": 8}
# IDs internes buggés du client PoE2 (correctif repris de client log.ahk, Lailloken — MIT).
BUGGED_AREA_IDS = {"c_g2_9_2_": "c_g2_9_2", "c_g3_16_": "c_g3_16"}
RE_AREA = re.compile(r'Generating level (\d+) area "([^"]+)"')
RE_LEVEL = re.compile(r"is now level (\d+)", re.IGNORECASE)


def now() -> datetime:
    return datetime.now(UTC)


def iso(dt: datetime) -> str:
    return dt.isoformat(timespec="seconds")


def from_iso(text: str) -> datetime:
    return datetime.fromisoformat(text)


def fmt_dur(seconds: float) -> str:
    s = max(0, int(seconds))
    return f"{s // 3600:02d}:{s % 3600 // 60:02d}:{s % 60:02d}"


def slugify(text: str) -> str:
    """Slug canonical d'un nom de zone de l'index (jamais d'un nom brut de log)."""
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-") or "zone"


def parse_line(line: str) -> dict[str, Any] | None:
    """Filtrage 100 % local : seules les lignes zone/level produisent un événement.
    Chat, whispers, lignes système = None (jamais conservées, jamais émises)."""
    m = RE_AREA.search(line)
    if m:
        raw_id = m.group(2).lower()
        return {"type": "area", "id": BUGGED_AREA_IDS.get(raw_id, raw_id), "level": int(m.group(1))}
    m = RE_LEVEL.search(line)
    if m:
        return {"type": "level", "level": int(m.group(1))}
    return None


def g_index(cps: dict[str, Any], pos: dict[str, Any] | None) -> int | None:
    """Index global d'une position {act, step} dans l'ordre canonique des actes."""
    if not pos or not pos.get("act"):
        return None
    g = 0
    for a in cps["acts"]:
        if a["id"] == pos["act"]:
            return g + max(0, min(int(pos.get("step", 0)), len(a["steps"]) - 1))
        g += len(a["steps"])
    return None


def _completion(step: dict[str, Any]) -> dict[str, Any] | None:
    """S19 : prédicat de complétion DÉCLARÉ en data. Aucun parse d'objectif."""
    return step.get("completion") or None


def _zone_hit(area_id: str, aid: str | None) -> bool:
    """S19 : match par aid canonique (événement lowercase, clés mixed-case en lowercase)."""
    return bool(aid) and area_id == aid.lower()


def _own_zone(step: dict[str, Any], area_id: str) -> bool:
    return _zone_hit(area_id, step.get("area_id"))


def _triggered_map(w: dict[str, Any]) -> dict[str, Any]:
    """S20/I3 : triggered = MAP par étape {sid:{at,area,via}} ; migration douce du slot
    string pré-S20 ; purge à toute écriture de position (advance + garde save_json)."""
    t = w.get("triggered")
    if isinstance(t, str):
        t = {t: {"at": None, "area": None, "via": "legacy-slot"}}
    elif not isinstance(t, dict):
        t = {}
    w["triggered"] = t
    return t


def _pending_requires(st: dict[str, Any], comp: dict[str, Any]) -> list[str]:
    """S19/P3 : une zone ne prouve JAMAIS une action ; confirmation = tasks_confirmed."""
    conf = st.get("tasks_confirmed") or {}
    return [t for t in (comp.get("requires") or []) if not conf.get(t)]


def _mark_completion(st: dict[str, Any], step: dict[str, Any], pending: list[str]) -> None:
    st.setdefault("completion_status", {})[step["id"]] = {
        "state": "traversed" if pending else "completed",
        "pending": list(pending), "at": iso(now())}


def _journal(st: dict[str, Any], frm: Any, to: Any, reason: str, actor: str) -> None:
    """S18 : tout mouvement non +1 est journalisé (source de skipped_manual, S22)."""
    st.setdefault("journal", []).append(
        {"ts": iso(now()), "from": frm, "to": to, "reason": reason, "actor": actor})


def _same_run(a: dict[str, Any], b: dict[str, Any]) -> bool:
    ra, rb = a.get("run_id"), b.get("run_id")
    if ra and rb:
        return ra == rb
    return (a.get("created_at"), a.get("name")) == (b.get("created_at"), b.get("name"))


def _atomic_write(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    tmp.replace(path)


def active_seconds(st: dict[str, Any]) -> float:
    total = st["timing"].get("active_s", 0.0)
    rs = st["timing"].get("running_since")
    if rs:
        total += (now() - from_iso(rs)).total_seconds()
    return total


def settle(st: dict[str, Any]) -> None:
    """Crédite le temps écoulé depuis running_since à l'acte courant (total + par acte)."""
    rs = st["timing"].get("running_since")
    if rs:
        t = now()
        delta = (t - from_iso(rs)).total_seconds()
        st["timing"]["active_s"] = st["timing"].get("active_s", 0.0) + delta
        act = st["position"]["act"]
        per_act = st["timing"].setdefault("per_act_s", {})
        per_act[act] = per_act.get(act, 0.0) + delta
        st["timing"]["running_since"] = iso(t)


def get_act(cps: dict[str, Any], act_id: str) -> dict[str, Any]:
    return next(a for a in cps["acts"] if a["id"] == act_id)


def current_step(st: dict[str, Any], cps: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any], int]:
    act = get_act(cps, st["position"]["act"])
    idx = min(st["position"]["step"], len(act["steps"]) - 1)
    return act, act["steps"][idx], idx


def record_split(st: dict[str, Any], label: str) -> None:
    st.setdefault("splits", []).append({
        "label": label,
        "active_s": round(active_seconds(st), 1),
        "wall": iso(now()),
        "act": st["position"]["act"],
        "step": st["position"]["step"],
    })


def scoped_acts(cps: dict[str, Any], st: dict[str, Any]) -> list[dict[str, Any]]:
    acts = cps["acts"]
    if st["run"].get("scope") == "acts14":
        acts = [a for a in acts if a["id"] in SCOPE_ACTS14]
    return acts


class LocalEngine:
    """Moteur de déroulement local (extraction standalone de campaign_watcher/tracker).

    Données : canonical_steps.json seul (stdlib json). Les ids d'étape aN-sM sont
    dérivés de l'ordre canonique (le fichier source ne porte pas d'id). `areas` est
    injectable (probe de parité) ; par défaut il est dérivé de l'index canonical
    (nom + acte par aid, 1re occurrence) — le reader ne dépend d'AUCUN fichier workspace.
    """

    def __init__(self, steps_file: Path, state_file: Path, *, debounce: float = 5.0,
                 dry_run: bool = False, no_level_splits: bool = False, verbose: bool = False,
                 send_only_zone_slugs: bool = True, outbox_file: Path | None = None,
                 areas: dict[str, dict[str, Any]] | None = None):
        self.state_file = Path(state_file)
        self.debounce = debounce
        self.dry_run = dry_run
        self.no_level_splits = no_level_splits
        self.verbose = verbose
        self.send_only_zone_slugs = bool(send_only_zone_slugs)
        self.outbox_file = Path(outbox_file) if outbox_file else None
        self.outbox: deque = deque(maxlen=4096)  # queue locale §4 — JAMAIS envoyée en R1
        self._run_uuid: dict[str, str] = {}  # run_id local -> uuid pseudo-anonyme (mémoire seule)
        self._tlock = threading.RLock()
        self.last: dict[str, Any] = {}  # debounce (même zone < debounce s = doublon)
        raw = json.loads(Path(steps_file).read_text(encoding="utf-8"))
        acts = []
        self.zone_index: dict[str, dict[str, Any]] = {}
        default_areas: dict[str, dict[str, Any]] = {}
        for ai, a in enumerate(raw["acts"], start=1):
            steps = []
            for si, s in enumerate(a["steps"], start=1):
                steps.append({"id": f"a{ai}-s{si}", "area_id": s.get("area_id"),
                              "area": s.get("area"), "objective": s.get("objective"),
                              "completion": s.get("completion")})
                aid = (s.get("area_id") or "").lower()
                if aid and aid not in self.zone_index:
                    self.zone_index[aid] = {"slug": slugify(s.get("area") or aid), "act": ai}
                    default_areas[aid] = {"name": s.get("area") or aid, "act": ai}
            acts.append({"id": a["id"], "label": a.get("label", a["id"]), "steps": steps})
        self.cps = {"acts": acts}
        self.areas = areas if areas is not None else default_areas

    # --- S18 : verrou partagé inter-processus + écrivain unique de position ---

    @contextmanager
    def state_lock(self, timeout: float = 10.0):
        """RLock intra-processus + verrou fichier (msvcrt ; libéré par l'OS si crash)."""
        with self._tlock:
            lock_path = self.state_file.with_name(self.state_file.name + ".lock")
            lock_path.parent.mkdir(parents=True, exist_ok=True)
            fh = open(lock_path, "a+b")
            try:
                if os.name == "nt":
                    import msvcrt
                    fh.seek(0)
                    deadline = time.monotonic() + timeout
                    while True:
                        try:
                            msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
                            break
                        except OSError:
                            if time.monotonic() >= deadline:
                                raise TimeoutError(f"[reader] verrou run_state occupé > {timeout:g}s")
                            time.sleep(0.02)
                else:  # pragma: no cover — plateforme de dev = Windows
                    import fcntl
                    fcntl.flock(fh, fcntl.LOCK_EX)
                try:
                    yield
                finally:
                    if os.name == "nt":
                        fh.seek(0)
                        msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
                    else:  # pragma: no cover
                        fcntl.flock(fh, fcntl.LOCK_UN)
            finally:
                fh.close()

    def load_state(self) -> dict[str, Any] | None:
        if not self.state_file.is_file():
            return None
        return json.loads(self.state_file.read_text(encoding="utf-8"))

    def _sync_triggered(self, st: dict[str, Any]) -> None:
        """S20/I3 : purge du triggered à TOUTE écriture de position ; re-seed de l'étape
        courante si watcher.last_area = sa zone propre (preuve d'entrée déjà tracée, P5)."""
        w = st.get("watcher")
        if not isinstance(w, dict):
            return
        tmap: dict[str, Any] = {}
        cur = st.get("position") or {}
        try:
            act = get_act(self.cps, cur.get("act"))
            step = act["steps"][max(0, min(int(cur.get("step", 0)), len(act["steps"]) - 1))]
            comp = step.get("completion") or {}
            la = w.get("last_area") or {}
            aid = step.get("area_id")
            if (comp.get("evidence") == "exit" and aid
                    and str(la.get("id") or "").lower() == str(aid).lower()):
                tmap[step["id"]] = {"at": iso(now()), "area": str(la["id"]).lower(),
                                    "via": "position-write"}
        except (StopIteration, KeyError, TypeError, ValueError):
            pass
        w["triggered"] = tmap

    def advance(self, st: dict[str, Any], cursor: dict[str, Any], evidence: str | None = None,
                actor: str = "externe", reason: str | None = None, reset: bool = False) -> dict[str, Any]:
        """S18 : ÉCRIVAIN UNIQUE de position (monotone, journalisé). +1 auto = PAS de journal ;
        recul/run finie = refus ; tout autre mouvement = journal {ts,from,to,reason,actor}."""
        cur = st.get("position") or {}
        ci, ti = g_index(self.cps, cur), g_index(self.cps, cursor)
        if ti is None:
            return {"ok": False, "moved": False, "position": cur, "refused": "unknown_act"}
        if (st.get("run") or {}).get("finished_at") and not reset:
            return {"ok": False, "moved": False, "position": cur, "refused": "finished"}
        if ci is not None and ti < ci and not reset:
            _journal(st, cur, cursor, f"recul refusé ({evidence or 'avance'})", actor)
            return {"ok": False, "moved": False, "position": cur, "refused": "backward"}
        if ci is not None and ti == ci and not reset:
            return {"ok": True, "moved": False, "position": cur}
        if reset or ci is None or ti != ci + 1:
            _journal(st, cur, cursor, reason or ("reset explicite" if reset else "saut manuel"), actor)
        st["position"] = {"act": cursor["act"], "step": cursor["step"]}
        self._sync_triggered(st)
        return {"ok": True, "moved": True, "position": st["position"]}

    def _guard_state_write(self, data: dict[str, Any], reset: bool = False, actor: str | None = None) -> None:
        """S18 : garde au point d'écriture (sous state_lock, disque relu) : recul refusé,
        finished_at non effaçable, step_splits/journal jamais réduits, saut non tracé journalisé."""
        disk = self.load_state()
        if not disk or not disk.get("run"):
            return
        dj = disk.get("journal") or []
        nj = data.get("journal") or []
        if len(nj) < len(dj):
            nj = list(dj)  # un écrivain périmé ne tronque jamais le journal
        data["journal"] = nj
        if reset or not _same_run(disk["run"], data.get("run") or {}):
            if (disk.get("position") or {}) != (data.get("position") or {}):
                _journal(data, disk.get("position"), data.get("position"),
                         "reset explicite (nouvelle run)", actor or "externe")
                self._sync_triggered(data)
            return
        di = g_index(self.cps, disk.get("position"))
        ni = g_index(self.cps, data.get("position"))
        if di is not None and ni is not None:
            if ni < di:
                _journal(data, disk.get("position"), data.get("position"),
                         "recul refusé (écrivain non autorisé)", actor or "garde S18")
                data["position"] = disk["position"]
            elif ni > di + 1 and not any(e.get("to") == data.get("position") for e in nj[len(dj):]):
                _journal(data, disk.get("position"), data.get("position"),
                         "saut avant non tracé (écriture directe)", actor or "externe")
            if (data.get("position") or {}) != (disk.get("position") or {}):
                self._sync_triggered(data)
        dsp = disk.get("step_splits") or []
        if len(data.get("step_splits") or []) < len(dsp):
            data["step_splits"] = dsp  # splits jamais réduits
        if disk["run"].get("finished_at") and not data["run"].get("finished_at"):
            _journal(data, disk.get("position"), data.get("position"),
                     "résurrection refusée (finished_at restauré)", actor or "garde S18")
            data["run"]["finished_at"] = disk["run"]["finished_at"]

    def save_json(self, data: dict[str, Any], *, reset: bool = False, actor: str | None = None) -> None:
        """Écriture atomique de l'état sous verrou partagé + garde S18."""
        with self.state_lock():
            self._guard_state_write(data, reset=reset, actor=actor)
            _atomic_write(self.state_file, data)

    def advance_step(self, st: dict[str, Any], label: str | None = None) -> tuple[bool, list[str]]:
        """Avance d'une étape (split auto, transition d'acte, fin de run selon le scope)."""
        settle(st)
        act, step, idx = current_step(st, self.cps)
        record_split(st, label or f"Fin étape : {step.get('area') or step['id']}")
        lines: list[str] = []
        if idx + 1 < len(act["steps"]):
            self.advance(st, {"act": act["id"], "step": idx + 1}, evidence=label, actor="auto+1")
            return False, lines
        acts = scoped_acts(self.cps, st)
        ids = [a["id"] for a in acts]
        aidx = ids.index(act["id"]) if act["id"] in ids else len(ids) - 1
        record_split(st, f"Fin {act['label']}")
        if aidx + 1 < len(ids):
            self.advance(st, {"act": ids[aidx + 1], "step": 0}, evidence=label, actor="auto+1")
            return False, lines
        st["timing"]["running_since"] = None
        st["run"]["finished_at"] = iso(now())
        scope_txt = " (scope Actes 1-4)" if st["run"].get("scope") == "acts14" else ""
        lines.append(f"[reader] RUN TERMINÉE{scope_txt} — temps total {fmt_dur(active_seconds(st))}. Bravo !")
        return True, lines

    def new_state(self) -> dict[str, Any]:
        """Nouvelle run locale (schéma aligné sur le watcher : run_id r...-uuid6, step_splits:[])."""
        return {"schema": 1, "patch": PATCH,
                "run": {"run_id": "r" + now().strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:6],
                        "name": "Run " + iso(now())[:16], "class": None,
                        "ascendancy": None, "build": None, "created_at": iso(now()),
                        "target_total_h": None, "finished_at": None, "scope": "acts14"},
                "position": {"act": "A1", "step": 0},
                "timing": {"active_s": 0.0, "running_since": iso(now()), "per_act_s": {}},
                "splits": [], "step_splits": [], "notes": [], "build_summary": None, "rewards_confirmed": {}}

    def handle_event(self, ev: dict[str, Any], st: dict[str, Any],
                     last: dict[str, Any] | None = None) -> bool:
        """Traite un événement ; True si la run est terminée. Mutate st (sauvegardé sauf dry_run).
        S14/S19 : entrée propre zone = déclenche ; sortie/entrée vers zone_cible DÉCLARÉE = valide ;
        une seule avance par événement (I2 : +1 via advance_step → advance S18)."""
        last = self.last if last is None else last
        prefix = "[dry] " if self.dry_run else ""
        if ev["type"] == "level":
            if not self.no_level_splits:
                settle(st)
                record_split(st, f"Level {ev['level']}")
                if not self.dry_run:
                    self.save_json(st)
            print(f"{prefix}[level] niveau {ev['level']} atteint.")
            return False
        area_id = ev["id"]
        info = self.areas.get(area_id)
        name = info["name"] if info else area_id
        t = time.monotonic()
        if last.get("id") == area_id and t - last.get("t", 0) < self.debounce:
            return False  # reload de zone / doublon
        last["id"], last["t"] = area_id, t
        st.setdefault("watcher", {})["last_area"] = {
            "id": area_id, "name": name, "level": ev["level"], "wall": iso(now())}
        if not self.dry_run:
            self.save_json(st)
        self._emit_zone(st, area_id)  # contrat §4 → queue locale (filtrage 100 % local)
        act, step, idx = current_step(st, self.cps)
        w = st.setdefault("watcher", {})
        own = _own_zone(step, area_id)
        tmap = _triggered_map(w)
        triggered = step["id"] in tmap
        comp = _completion(step)
        if comp is None:
            print(f"{prefix}[S19] étape {step['id']} SANS prédicat completion — aucune auto-avance (next manuel).")
            return False
        ctype = comp.get("type")
        target = comp.get("zone_cible")

        def _save() -> None:
            if not self.dry_run:
                self.save_json(st)

        def _after_advance(finished: bool, lines: list[str], label: str) -> bool:
            """Chaînage transition d'acte : trigger de la nouvelle étape si evidence exit + zone propre."""
            _save()
            print(f"{prefix}[auto] {label} -> étape validée ({fmt_dur(active_seconds(st))}).")
            if finished:
                print("\n".join(prefix + ln for ln in lines))
                return True
            _, nstep, _ = current_step(st, self.cps)
            ncomp = _completion(nstep)
            ntmap = _triggered_map(w)
            if ncomp and ncomp.get("evidence") == "exit" and _own_zone(nstep, area_id):
                ntmap[nstep["id"]] = {"at": iso(now()), "area": area_id}
                _save()
                print(f"{prefix}[S14] {nstep['id']} déclenchée (entrée {name} tracée).")
            else:
                _save()  # S20 : map déjà purgée par advance (écriture de position)
            return False

        def _validate(via: str) -> bool:
            """Valide sur preuve de déplacement ; requires non confirmés = TRAVERSÉE (P3)."""
            pending = _pending_requires(st, comp)
            _mark_completion(st, step, pending)
            suffix = f" — traversée (requires non confirmés : {', '.join(pending)})" if pending else ""
            finished, lines = self.advance_step(st, f"Auto: {via} {name}{suffix}")
            etat = "traversée" if pending else "complétée"
            return _after_advance(finished, lines, f"{via} {name} — {step['id']} ({etat})")

        if comp.get("evidence") == "enter":
            # reach / act_transition / run_finish : validée à l'ENTRÉE de zone_cible (aid DÉCLARÉ),
            # jamais sur sa zone de départ.
            hit = _zone_hit(area_id, target)
            if not hit and ctype in ("act_transition", "run_finish"):
                # Fallback déclaré par le TYPE : transition d'acte détectée (acte > courant).
                hit = bool(info and info["act"] > ACT_MAP_ACT.get(act["id"], 99))
            if hit:
                return _validate("entré")
            if own:
                print(f"{prefix}[S19] entré {name} — zone de DÉPART de l'étape {step['id']} "
                      f"(cible : {target}) : aucune avance.")
            elif self.verbose:
                print(f"{prefix}[zone] {name} (lv {ev['level']}) — pas la cible de l'étape {step['id']}.")
            return False

        # do_then_exit / composite (evidence exit) : entrée/re-entrée propre zone = déclenche, JAMAIS valide.
        if own:
            if not triggered:
                tmap[step["id"]] = {"at": iso(now()), "area": area_id}
                _save()
                print(f"{prefix}[S14] entré {name} — étape {step['id']} déclenchée (entrée tracée). "
                      f"À FAIRE : {step['objective']}")
            else:
                print(f"{prefix}[S14] re-entré {name} — aucune avance (étape {step['id']} déjà déclenchée ; "
                      f"validation à la sortie vers {target}).")
            if _zone_hit(area_id, target):
                print(f"{prefix}[info] cible dans la MÊME zone ({target}) : `next` manuel "
                      "(une re-entrée ne valide jamais).")
            return False
        # Sortie vers zone_cible DÉCLARÉE : valide SEULEMENT si l'étape a été déclenchée (I3).
        if _zone_hit(area_id, target):
            if not triggered:
                fb = " ; `next` manuel possible" if comp.get("manual_fallback") else ""
                print(f"{prefix}[S19] sortie vers {name} ignorée — étape {step['id']} NON déclenchée "
                      f"(entrée dans sa zone non tracée){fb}.")
                return False
            return _validate("quitte vers")
        if area_id.endswith("_town"):
            print(f"{prefix}[ville] {name} — reco : upgrade arme/flasks, vérifier résistances, points de quête.")
            return False
        if self.verbose:
            print(f"{prefix}[zone] {name} (lv {ev['level']}) — pas le checkpoint courant.")
        return False

    def handle_event_fresh(self, ev: dict[str, Any]) -> str:
        """S6 : recharge l'état avant CHAQUE événement live (anti-écrasement du timing).
        Retour : "ok" | "absent" (ignoré, JAMAIS recréé) | "finished" | "done" (arrêt propre).
        S21a : exception = événement SAUTÉ + journalisé, jamais de mort du tail."""
        try:
            st = self.load_state()
            if st is None:
                print("[reader] run_state absent — événement ignoré (aucune recréation).", file=sys.stderr)
                return "absent"
            if st.get("run", {}).get("finished_at"):
                print("[reader] run terminée — arrêt du tail (--new-run pour repartir).")
                return "finished"
            return "done" if self.handle_event(ev, st) else "ok"
        except Exception:  # noqa: BLE001 — S21a : événement SAUTÉ + journalisé
            print(f"[reader] événement SAUTÉ (exception) ev={ev} :\n{traceback.format_exc()}", file=sys.stderr)
            return "ok"

    def _emit_zone(self, st: dict[str, Any], area_id: str) -> dict[str, Any] | None:
        """Contrat §4 : enveloppe liste blanche EXHAUSTIVE → queue locale. JAMAIS envoyée (R1).
        Fail-closed : garde send_only_zone_slugs désactivée ou zone hors index canonical
        = AUCUNE enveloppe (jamais de nom brut, jamais de ligne brute, jamais de chemin)."""
        if not self.send_only_zone_slugs:
            return None
        zi = self.zone_index.get(area_id)
        if zi is None:
            return None
        local_rid = (st.get("run") or {}).get("run_id") or "local"
        pseudo = self._run_uuid.setdefault(local_rid, str(uuid.uuid4()))
        env = {"schema_version": SCHEMA_VERSION, "event_id": str(uuid.uuid4()),
               "run_id": pseudo, "event": "ZONE_ENTERED", "zone_slug": zi["slug"],
               "act": zi["act"], "elapsed_ms": max(0, int(round(active_seconds(st) * 1000)))}
        if tuple(env) != EVENT_FIELDS:  # liste blanche exhaustive, par construction
            raise AssertionError("enveloppe hors contrat §4")
        self.outbox.append(env)
        if self.outbox_file is not None:
            try:
                self.outbox_file.parent.mkdir(parents=True, exist_ok=True)
                with self.outbox_file.open("a", encoding="utf-8") as fh:
                    fh.write(json.dumps(env, ensure_ascii=False) + "\n")
            except OSError:
                print("[reader] outbox locale indisponible (enveloppe gardée en mémoire) :\n"
                      + traceback.format_exc(), file=sys.stderr)
        return env


# --- S13 : tail robuste rotation/recréation/troncature (extraction campaign_watcher) ---


def _open_log(path: Path):
    """Lecture binaire, partage READ|WRITE|DELETE sous Windows (CreateFileW + msvcrt).
    Le CRT Python n'accorde pas FILE_SHARE_DELETE : sans ce partage, notre handle
    bloquerait la rotation/recréation du Client.txt par le jeu. JAMAIS d'écriture."""
    if os.name != "nt":
        return path.open("rb")
    import ctypes
    import msvcrt
    from ctypes import wintypes
    if not path.is_file():
        raise FileNotFoundError(str(path))
    create = ctypes.windll.kernel32.CreateFileW
    create.restype = wintypes.HANDLE
    create.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD,
                       ctypes.c_void_p, wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
    # GENERIC_READ, FILE_SHARE_READ|WRITE|DELETE, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL
    h = create(str(path), 0x80000000, 0x1 | 0x2 | 0x4, None, 3, 0x80, None)
    if h in (None, ctypes.c_void_p(-1).value):
        raise OSError(f"CreateFileW a échoué sur {path}")
    return os.fdopen(msvcrt.open_osfhandle(h, os.O_RDONLY | os.O_BINARY), "rb")


def _log_sig(st: os.stat_result) -> tuple:
    """Identité de l'OBJET fichier — dev + inode (index NTFS) + ctime (CreationTime Windows)."""
    return (st.st_dev, st.st_ino, st.st_ctime)


def _last_area_line(fh) -> str | None:
    """Dernière ligne zone sur les 16 derniers Mo (rattrapage démarrage/rotation)."""
    fh.seek(0, 2)
    size = fh.tell()
    fh.seek(max(0, size - 16777216))
    tail = fh.read().decode("utf-8", errors="replace")
    last_line = None
    for line in tail.splitlines():
        if RE_AREA.search(line):
            last_line = line
    fh.seek(0, 2)
    return last_line


def _tail_lines(path: Path, poll: float, stop: Any = None, retry: float = 2.0):
    """S13 : générateur de lignes live, robuste rotation/recréation/troncature.
    À chaque EOF : os.stat(path) — identité (dev/ino/ctime) différente ou tell() > taille
    → handle rouvert + rattrapage dernière ligne zone (16 Mo) puis seek end, journalisé.
    Absent → attente/réouverture périodique journalisées. Arrêt propre sur stop.is_set().
    Lecture binaire : tell() = offset octets fiable. os.stat(path) des DEUX côtés
    (fstat CRT tronque les temps à la seconde sous Windows) + garde ino à l'ouverture."""
    fh = None
    sig = None
    catchup = False
    warned_absent = False
    try:
        while stop is None or not stop.is_set():
            if fh is None:
                try:
                    fh = _open_log(path)
                except OSError:
                    if not warned_absent:
                        print(f"[reader] {path.name} absent — attente de recréation (réessai ~{retry:g} s).",
                              file=sys.stderr)
                        warned_absent = True
                    time.sleep(retry)
                    continue
                try:
                    st = os.stat(path)
                    same = os.fstat(fh.fileno()).st_ino == st.st_ino
                except OSError:
                    same = False
                if not same:
                    fh.close()
                    fh = None
                    catchup = True
                    continue
                warned_absent = False
                sig = _log_sig(st)
                if catchup:
                    catchup = False
                    last_line = _last_area_line(fh)
                    if last_line:
                        yield last_line
                fh.seek(0, 2)
            line = fh.readline()
            if line:
                yield line.decode("utf-8", errors="replace")
                continue
            try:
                st = os.stat(path)
            except OSError:
                print(f"[reader] {path.name} absent — handle fermé, attente de recréation.", file=sys.stderr)
                fh.close()
                fh = None
                catchup = True
                continue
            if _log_sig(st) != sig or fh.tell() > st.st_size:
                reason = "troncature" if _log_sig(st) == sig else "remplacement"
                print(f"[reader] log rotaté, handle rouvert ({reason} détecté : {path.name}).")
                fh.close()
                fh = None
                catchup = True
                continue
            time.sleep(poll)
    finally:
        if fh is not None:
            fh.close()


def tail_loop(engine: LocalEngine, path: Path, poll: float, stop: Any) -> None:
    """S21a : watchdog — le tail ne meurt JAMAIS silencieusement. Exception hors garde
    par-événement = traceback journalisée + relance backoff 1→30 s (reset sur ligne
    traitée) + rattrapage dernière ligne zone ; stop.is_set() respecté partout."""
    backoff = 1.0
    while not stop.is_set():
        try:
            for line in _tail_lines(path, poll, stop):
                if stop.is_set():
                    return
                backoff = 1.0
                ev = parse_line(line)
                if ev and engine.handle_event_fresh(ev) in ("finished", "done"):
                    stop.set()
                    return
            return  # générateur épuisé = stop posé (arrêt propre)
        except Exception:  # noqa: BLE001 — S21a : traceback + relance, jamais de mort silencieuse
            if stop.is_set():
                return
            print("[reader] tail interrompu par exception — traceback :\n"
                  + traceback.format_exc(), file=sys.stderr)
            print(f"[reader] relance du tail dans {backoff:g} s (backoff).", file=sys.stderr)
            if stop.wait(backoff):
                return
            backoff = min(backoff * 2.0, 30.0)
            try:
                # Rattrapage post-exception : la zone courante pendant le backoff n'est pas perdue.
                with _open_log(path) as fh:
                    last_line = _last_area_line(fh)
                if last_line:
                    ev = parse_line(last_line)
                    if ev and engine.handle_event_fresh(ev) in ("finished", "done"):
                        stop.set()
                        return
            except Exception:  # noqa: BLE001
                print("[reader] rattrapage post-exception échoué :\n" + traceback.format_exc(), file=sys.stderr)


# --- S21a : journal stdout/stderr (pythonw perd stderr — toute trace était perdue, RC6) ---


class _TeeStream:
    """Duplique stdout/stderr vers le journal (UTF-8 append, horodaté UTC). Fonctionne
    sous pythonw (flux None) ; une erreur du journal ne casse JAMAIS le reader."""

    def __init__(self, orig: Any, fh: Any, tag: str, lock: Any):
        self.orig, self.fh, self.tag, self.lock = orig, fh, tag, lock
        self._pending = ""
        self.encoding = "utf-8"

    def write(self, s: str) -> int:
        if self.orig is not None:
            try:
                self.orig.write(s)
            except Exception:  # noqa: BLE001 — flux original mort : journal seul
                pass
        with self.lock:
            self._pending += s
            while "\n" in self._pending:
                line, self._pending = self._pending.split("\n", 1)
                self._journal(line)
        return len(s)

    def _journal(self, line: str) -> None:
        try:
            self.fh.write(f"{iso(now())} [{self.tag}] {line}\n")
            self.fh.flush()
        except Exception:  # noqa: BLE001 — le journal ne doit jamais casser le reader
            pass

    def flush(self) -> None:
        if self.orig is not None:
            try:
                self.orig.flush()
            except Exception:  # noqa: BLE001
                pass
        with self.lock:
            if self._pending:
                self._journal(self._pending)
                self._pending = ""

    def isatty(self) -> bool:
        return False

    def reconfigure(self, **kw: Any) -> None:
        if self.orig is not None and hasattr(self.orig, "reconfigure"):
            try:
                self.orig.reconfigure(**kw)
            except Exception:  # noqa: BLE001
                pass

    def close(self) -> None:
        self.flush()
        try:
            self.fh.close()
        except Exception:  # noqa: BLE001
            pass


def setup_journal(log_path: Path) -> bool:
    """Branche stdout/stderr sur le journal (avant tout traitement). Journal impossible
    = démarrage quand même, signalé si possible."""
    try:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        fh = log_path.open("a", encoding="utf-8", errors="replace")
    except OSError as exc:
        if sys.stderr is not None:
            print(f"[reader] journal indisponible ({exc}) — démarrage sans journal.", file=sys.stderr)
        return False
    lock = threading.Lock()
    sys.stdout = _TeeStream(sys.stdout, fh, "out", lock)
    sys.stderr = _TeeStream(sys.stderr, fh, "err", lock)
    return True


# --- Config locale (config.json gitignoré ; modèle : config.example.json) ---

DEFAULT_CONFIG = {
    "mode": "local",
    "api_base_url": "",
    "client_txt": "",
    "steps_file": "../data/canonical_steps.json",
    "state_file": "runs/run_state.local.json",
    "journal_file": "runs/log_watcher.log",
    "outbox_file": None,
    "send_only_zone_slugs": True,
    "consent": {"consent_version": None, "accepted": False, "at": None},
}
_PATH_KEYS = ("steps_file", "state_file", "journal_file", "outbox_file")


def load_config(path: str | Path) -> dict[str, Any]:
    """Charge config.json (défauts si absent). Chemins relatifs = dossier du config.
    R1 : mode 'local' OBLIGATOIRE (tout autre mode = refus, aucun envoi implémenté).
    Aucun identifiant sensible n'est lu ici (device_token = appairage R2+, jamais touché en R1)."""
    path = Path(path)
    cfg = json.loads(json.dumps(DEFAULT_CONFIG))
    if path.is_file():
        cfg.update(json.loads(path.read_text(encoding="utf-8")))
    base = path.parent
    for k in _PATH_KEYS:
        v = cfg.get(k)
        if v:
            p = Path(v)
            cfg[k] = str(p if p.is_absolute() else (base / p))
    if str(cfg.get("mode", "local")).lower() != "local":
        raise SystemExit("[reader] R1 = MODE LOCAL PUR : mode non-local refusé (envoi = sprint R2).")
    return cfg


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Reader local FasterExile (R1, mode local pur) : tail Client.txt en lecture seule, "
                    "auto-avance locale, enveloppes contrat §4 en queue locale — AUCUN envoi.")
    parser.add_argument("--config", default=str(READER_DIR / "config.json"), help="Config locale (gitignorée).")
    parser.add_argument("--client-txt", default=None, help="Chemin du Client.txt du jeu (sinon config client_txt).")
    parser.add_argument("--replay", default=None, help="Rejouer un fichier log au lieu du log live.")
    parser.add_argument("--speed", type=float, default=0.05, help="Pause entre lignes en mode --replay (s).")
    parser.add_argument("--dry-run", action="store_true", help="Afficher les actions sans modifier l'état.")
    parser.add_argument("--no-level-splits", action="store_true", help="Ne pas marquer de split à chaque level-up.")
    parser.add_argument("--debounce", type=float, default=5.0, help="Anti-doublon même zone (s).")
    parser.add_argument("--poll", type=float, default=0.5, help="Intervalle de lecture du log live (s).")
    parser.add_argument("--verbose", action="store_true", help="Afficher toutes les zones détectées.")
    parser.add_argument("--new-run", action="store_true", help="Nouvelle run (reset explicite tracé au journal).")
    args = parser.parse_args(argv)
    cfg = load_config(args.config)
    journal_on = setup_journal(Path(cfg["journal_file"]))
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")

    def _log_thread_exc(a: Any) -> None:
        print(f"[reader] exception NON interceptée (thread {getattr(a.thread, 'name', '?')}) :\n"
              + "".join(traceback.format_exception(a.exc_type, a.exc_value, a.exc_traceback)), file=sys.stderr)

    threading.excepthook = _log_thread_exc
    if journal_on:
        print(f"[reader] journal actif → {cfg['journal_file']} (pid {os.getpid()}).")
    if cfg.get("api_base_url"):
        print("[reader] api_base_url renseignée mais IGNORÉE — R1 mode local pur, aucun envoi (R2).")
    print("[reader] MODE LOCAL PUR (R1) : filtrage 100 % local, contrat §4 en queue locale uniquement. "
          "LECTURE SEULE : aucune entrée envoyée au jeu (ToS GGG).")
    engine = LocalEngine(Path(cfg["steps_file"]), Path(cfg["state_file"]),
                         debounce=args.debounce, dry_run=args.dry_run,
                         no_level_splits=args.no_level_splits, verbose=args.verbose,
                         send_only_zone_slugs=cfg.get("send_only_zone_slugs", True),
                         outbox_file=Path(cfg["outbox_file"]) if cfg.get("outbox_file") else None)
    try:
        if args.new_run:
            st = engine.new_state()
            engine.save_json(st, reset=True, actor="reader:new")
            print(f"[reader] nouvelle run {st['run']['run_id']} (reset tracé au journal).")
            return 0
        if args.replay:
            st = engine.load_state()
            if st is None:
                st = engine.new_state()
                if not args.dry_run:
                    engine.save_json(st, reset=True, actor="reader:replay")
            lines = Path(args.replay).read_text(encoding="utf-8", errors="replace").splitlines()
            for line in lines:
                ev = parse_line(line)
                if ev and engine.handle_event(ev, st):
                    return 0
                if args.speed > 0:
                    time.sleep(args.speed)
            print("[reader] replay terminé.")
            return 0
        client = args.client_txt or cfg.get("client_txt")
        if not client:
            print("[reader] client_txt manquant — config.json (client_txt) ou --client-txt.", file=sys.stderr)
            return 1
        path = Path(client)
        st = engine.load_state()
        if st is None:
            st = engine.new_state()
            engine.save_json(st, reset=True, actor="reader:start")
            print(f"[reader] nouvelle run locale {st['run']['run_id']} créée.")
        elif st["run"].get("finished_at"):
            print("[reader] run terminée — --new-run pour repartir.")
            return 1
        try:
            with _open_log(path) as fh:
                last_line = _last_area_line(fh)
            if last_line:
                ev = parse_line(last_line)
                if ev and engine.handle_event_fresh(ev) in ("finished", "done"):
                    return 0
        except Exception:  # noqa: BLE001 — absent au démarrage : le tail attend la recréation
            pass
        stop = threading.Event()
        print(f"[reader] tail de {path} — Ctrl+C pour arrêter.")
        try:
            tail_loop(engine, path, args.poll, stop)
        except KeyboardInterrupt:
            stop.set()
            print("\n[reader] arrêté (état sauvegardé à chaque événement).")
        return 0
    except KeyboardInterrupt:
        print("\n[reader] arrêté (état sauvegardé à chaque événement).")
        return 0
    except Exception as exc:  # noqa: BLE001
        print(f"[reader] ERREUR {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
