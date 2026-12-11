# Reader local FasterExile (MIT)

`log_watcher.py` : lecteur local **autonome, stdlib uniquement**, extraction du cœur
watcher de campagne — **mode local pur R1, AUCUN envoi** (aucun import réseau, vérifiable
par AST). Lecture seule de `Client.txt` (ToS GGG : jamais de RAM, injection ou inputs).

Moteur : curseur monotone + journal des mouvements manuels, prédicats de complétion
déclarés en data, tail robuste à la rotation/recréation/troncature du log (Windows
`CreateFileW FILE_SHARE_DELETE`), watchdog + journal UTF-8 horodaté, état frais rechargé
avant chaque événement. Filtrage 100 % local : seules des enveloppes minimales
`{schema_version, event_id, run_id pseudo-anonyme, event, zone_slug, act, elapsed_ms}`
vont en queue locale (mémoire + outbox optionnel) — jamais de lignes brutes, chemins
Windows ou pseudo. L'envoi réseau est une phase ultérieure (R2+), hors de ce fichier.

## Usage

```
python log_watcher.py --config config.json [--replay <log.txt> --dry-run] [--new-run]
```

Modèle de config (exemple minimal, **aucun secret** ; chemins relatifs = dossier du
config.json) :

```json
{
  "mode": "local",
  "api_base_url": "",
  "device_token": "",
  "client_txt": "D:\\PoE 2\\logs\\Client.txt",
  "steps_file": "canonical_steps.json",
  "state_file": "runs/run_state.local.json",
  "journal_file": "runs/log_watcher.log",
  "outbox_file": null,
  "send_only_zone_slugs": true
}
```

- `mode` doit être `local` (tout autre mode est refusé : aucun envoi implémenté).
- `steps_file` = index de campagne canonical (105 étapes Actes 1-4, patch 0.5.5).
  **Non public dans ce dépôt** (modèle B) : il est embarqué dans l'exécutable
  FasterExile Local (release), qui fournit aussi `config.json` via son assistant.
- `device_token` : emplacement réservé à l'appairage R2+ — jamais lu ni utilisé en R1.

## Tests

`test_log_watcher.py` (36 checks, stdlib unittest, sans réseau) est publié **tel quel**
pour audit. Il exige `../data/canonical_steps.json` et `config.example.json` (non
publics, modèle B) : il n'est **pas exécutable seul** depuis ce dépôt et est **exécuté en
CI privée** à chaque tag `v*` (avec la suite de régression workspace et le build exe).

## Licence

**MIT** (fichier `LICENSE` ci-joint) — périmètre : le reader seul. L'exécutable
FasterExile Local est un composant distinct sous licence fan-content propriétaire
(`LICENSE` à la racine du dépôt).