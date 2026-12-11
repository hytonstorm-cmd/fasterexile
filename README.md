# FasterExile Local — compagnon de campagne PoE2 (exe 100 % local)

> FasterExile is a fan-made community tool and is not affiliated with, endorsed, or sponsored by Grinding Gear Games. Path of Exile and all related assets, icons, and trademarks are the property of Grinding Gear Games.

Ce dépôt public distribue **l'exécutable** FasterExile Local (release) et le **code MIT du reader local** (`reader/`). Le code complet du projet (UI, données de campagne, orchestrateur, vocal) reste protégé dans un dépôt privé — modèle B hybride. Données indexées **0.5.5** (105 étapes, Actes 1-4).

## 1. Installer (installateur per-user ou exe portable)

1. Télécharger depuis la release **v0.5.5-local4** : soit **`FasterExile-Setup-0.5.5-local4.exe`** (installateur per-user **sans admin**, recommandé — choix des 3 chemins PoE2/exe/données, raccourcis, désinstallation avec conservation des données sur demande ; voir `README_LOCAL.md` §1bis), soit `FasterExile-local.exe` portable + `SHA256SUMS` (+ `README_LOCAL.md`). Panel overlay visible dès le lancement, **icône tray** clic droit/double-clic, journal `runs/fasterexile.log`, hotkey `Ctrl+F9`, ✕ ou tray pour quitter.
2. **Vérifier l'empreinte AVANT d'exécuter** (PowerShell) :
   ```powershell
   Get-FileHash .\FasterExile-Setup-0.5.5-local4.exe -Algorithm SHA256
   Get-FileHash .\FasterExile-local.exe -Algorithm SHA256
   ```
   Comparer (insensible à la casse) aux lignes correspondantes de `SHA256SUMS` (couvre
   **les 2 binaires** : installateur + exe). Ne jamais exécuter un fichier dont le hash
   diffère. (`NOTICE` et `LICENSE`, aussi couverts par `SHA256SUMS`, sont à la racine de
   ce dépôt.)
3. Double-clic `FasterExile-local.exe`. Windows SmartScreen peut afficher « Windows a
   protégé votre ordinateur » (binaire **non signé** Authenticode) : **Informations
   complémentaires → Exécuter quand même**, après avoir vérifié le hash à l'étape 2.
4. Au premier lancement : un **assistant** s'ouvre — `Client.txt` auto-détecté (Steam
   `libraryfolders.vdf` + registre Windows, standalone GGG, chemins usuels), sinon champ +
   **Parcourir** + verdict. Choisir l'emplacement de `config.json` : portable à côté de
   l'exe ou `%APPDATA%\FasterExile`, puis **Enregistrer et continuer**. La page
   **http://localhost:8765** s'ouvre et le panel apparaît en bas d'écran.
5. **Icône tray** (zone de notification) : clic droit = menu « Ouvrir la page locale /
   Afficher-masquer panel / **Quitter FasterExile** », double-clic = page. **Quitter :
   bouton ✕ du panel ou tray → Quitter FasterExile** (fonctionne même panel masqué).
   Relancer l'exe ouvre simplement la page — **jamais de double serveur**.

Windows 10/11 x64. Aucune installation de Python requise (tout est embarqué).

## 2. Faux positif antivirus (Defender) — procédure

Le build est **sans UPX, sans obfuscation** ; le reader est MIT public (ci-dessous),
l'exe est fan-content propriétaire (`LICENSE`). Si Defender signale le fichier :

1. **Vérifier le hash** (§1.2) : hash différent de `SHA256SUMS` = fichier altéré, ne pas
   exécuter, re-télécharger depuis la release officielle.
2. Hash conforme = faux probable positif (PyInstaller non signé) : soumettre le fichier à
   Microsoft (https://www.microsoft.com/wdsi/filesubmission) et/ou ajouter une exclusion
   locale pour le dossier de l'exe (Sécurité Windows → Protection contre les virus et
   menaces → Gérer les paramètres → Exclusions).
3. Les notes de release documentent le résultat du scan Defender du binaire publié
   (hash + verdict) ; en cas de faux positif avéré, la procédure ci-dessus fait foi.

## 3. Limitations (mode local, ce build)

- **Offline uniquement** : aucune fonctionnalité en ligne, aucun appairage, aucun envoi.
- **Pas de refresh/resync embarqué** : données figées à l'index 0.5.5 ; la 1.0 exigera un
  nouveau build après resync des patch notes.
- **Layouts pleine résolution non embarqués** : les vignettes inline de la fiche restent
  disponibles.
- **Pas de vocal** (Voice Report exclu de ce deliverable).
- Le lecteur ne lit QUE `Client.txt` en **lecture seule** : jamais de RAM, jamais
  d'injection, jamais d'inputs envoyés au jeu (ToS GGG). La hotkey ne toggle que NOTRE panel.

## 4. Reader local MIT (audit)

- `reader/log_watcher.py` : lecteur autonome **stdlib uniquement**, mode local pur **sans
  envoi** (aucun import réseau), lecture seule `Client.txt`.
- `reader/test_log_watcher.py` : tests unitaires (36 checks), publiés **tels quels** pour audit.
- **Mention honnête** : ces tests exigent l'index de campagne `canonical_steps.json` et
  `config.example.json`, **non publics** (modèle B) — ils ne sont donc pas exécutables
  seuls depuis ce dépôt. Ils sont **exécutés en CI privée** à chaque tag `v*` (36 checks
  reader + suite de régression workspace + build exe), et la release n'est publiée que
  si cette CI est verte.
- Usage du reader : voir `reader/README.md`.

## 5. Licences

- `LICENSE` : **exe fan-content propriétaire** (gratuit, non commercial, disclaimer GGG
  texte exact, redistribution de l'exe non modifié avec licences intactes).
- `reader/LICENSE` : **MIT** (reader seul).
- `NOTICE` : reader MIT + Lailloken Exile-UI MIT + Cinzel SIL OFL 1.1 + disclaimer GGG.