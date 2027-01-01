#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-or-later
"""data-collector: erhebt öffentliche Beiträge aus dem Fediverse über die Mastodon-API.

Jede Serverantwort wird unverändert gespeichert, dazu Adresse, Zeitpunkt und Status.
Ein Lauf erledigt, was gerade fällig ist: Zeitleisten, Nachmessung, Schlagworte, Panel, Profile,
Folgelisten, Instanzkennzahlen und Instanzprobe. Fiel der Rechner oder das Netz aus, holt der nächste Lauf das Fehlende nach.
"""
import argparse
import collections
import contextlib
import fcntl
import gzip
import hashlib
import http.client
import json
import os
import re
import shutil
import signal
import sqlite3
import ssl
import subprocess
import sys
import threading
import time
import tomllib
import zlib
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.parse import quote, urljoin, urlsplit

VERSION = "2.0"
HIER = Path(__file__).resolve().parent
UTC = timezone.utc
ABBRUCH = threading.Event()
AUSGENOMMEN = "ausgenommen.txt"
SICHERUNG = "sicherung.json"
HOSTNAME = re.compile(r"^(?=.{4,253}$)([a-z0-9]([a-z0-9-]*[a-z0-9])?\.)+[a-z][a-z0-9-]*[a-z0-9]$")
NICHT_OEFFENTLICH = (".local", ".localhost", ".internal", ".lan", ".home.arpa", ".onion", ".i2p", ".test")


class KeinNetz(Exception):
    """Die Heimatinstanz ist nicht erreichbar, es liegt vermutlich am eigenen Anschluss."""


class ServerWeg(Exception):
    """Ein einzelner Server antwortet nicht oder nicht brauchbar."""


class Hinweis(Exception):
    """Meldung, mit der das Programm endet."""


def jetzt():
    return datetime.now(UTC)


def iso(zeit):
    return zeit.astimezone(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def lies_zeit(text):
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


def server_gueltig(name):
    return bool(name) and bool(HOSTNAME.match(name)) and not name.endswith(NICHT_OEFFENTLICH)


def pause(sekunden):
    """Wartet, endet aber sofort, wenn das Programm beendet werden soll."""
    if sekunden > 0:
        ABBRUCH.wait(sekunden)


# ---------------------------------------------------------------- Rohdaten

def starte_age(*angaben, **weitere):
    """Startet age in eigener Sitzung, damit Strg+C es nicht trifft. Unter systemd sorgt KillMode=mixed dafür."""
    try:
        return subprocess.Popen(["age", *map(str, angaben)], start_new_session=True, **weitere)
    except FileNotFoundError:
        raise Hinweis("Das Programm age fehlt, zu installieren mit: sudo apt install age") from None


class Rohdatei:
    """Schreibt je Anfrage eine JSON-Zeile. Fertig ist die Datei erst nach dem Umbenennen.

    Mit Empfängerdatei läuft alles durch age, Klartext erreicht den Datenträger dann nicht."""

    def __init__(self, basis, art, empfaenger=None):
        self.basis = basis
        self.beginn = jetzt()
        ordner = basis / "rohdaten" / f"{self.beginn:%Y-%m-%d}"
        ordner.mkdir(parents=True, exist_ok=True)
        stamm = f"{art}_{self.beginn:%Y-%m-%dT%H-%M-%SZ}"
        n = 1
        while any((ordner / f"{stamm}{e}").exists() for e in (
                ".jsonl.gz", ".jsonl.gz.age", ".teil", ".teil.age", ".abgebrochen.jsonl.gz", ".abgebrochen.jsonl.gz.age")):
            n += 1
            stamm = f"{art}_{self.beginn:%Y-%m-%dT%H-%M-%SZ}_{n}"
        endung = ".age" if empfaenger else ""
        self.ziel = ordner / f"{stamm}.jsonl.gz{endung}"
        self.teil = ordner / f"{stamm}.teil{endung}"
        self.sperre = threading.Lock()
        self.anfragen = self.fehler = self.empfangen = 0
        self.gestoert = False
        self.age = starte_age("-R", empfaenger, "-o", self.teil, stdin=subprocess.PIPE) if empfaenger else None
        self.datei = gzip.open(self.age.stdin if self.age else self.teil, "wt", encoding="utf-8", compresslevel=6)

    def zeile(self, inhalt):
        text = json.dumps(inhalt, ensure_ascii=False, separators=(",", ":"))
        with self.sperre:
            try:
                self.datei.write(text + "\n")
            except OSError:
                self.gestoert = True
                ABBRUCH.set()
                raise

    def abruf(self, **felder):
        with self.sperre:
            self.anfragen += 1
            self.empfangen += felder.get("empfangen") or 0
            if felder.get("fehler") or (felder.get("status") or 0) >= 500 or felder.get("status") == 429:
                self.fehler += 1
        self.zeile(felder)

    def schliesse(self, vollstaendig=True):
        try:
            self.datei.close()
            if self.age:
                self.age.stdin.close()
        except OSError:
            self.gestoert = True
        if (self.age and self.age.wait() != 0) or self.gestoert:
            ABBRUCH.set()
            raise Hinweis(f"{self.teil.name} ließ sich nicht vollständig schreiben, der Lauf zählt nicht")
        if not self.anfragen:
            self.teil.unlink()
            return None, None
        ziel = self.ziel if vollstaendig else self.ziel.with_name(
            self.ziel.name.replace(".jsonl.gz", ".abgebrochen.jsonl.gz"))
        with open(self.teil, "rb") as f:
            os.fsync(f.fileno())
            f.seek(0)
            summe = hashlib.file_digest(f, "sha256").hexdigest()
        os.replace(self.teil, ziel)
        ordner = os.open(ziel.parent, os.O_RDONLY)
        os.fsync(ordner)
        os.close(ordner)
        summen = self.basis / "pruefsummen"
        summen.mkdir(exist_ok=True)
        relativ = ziel.relative_to(self.basis).as_posix()
        with open(summen / f"{self.beginn:%Y-%m-%d}.sha256", "a", encoding="utf-8") as f:
            f.write(f"{summe}  {relativ}\n")
            f.flush()
            os.fsync(f.fileno())
        return relativ, summe


# ---------------------------------------------------------------- Abrufe

class Antwort:
    def __init__(self, status, kopf, text):
        self.status, self.kopf = status, kopf
        try:
            self.daten = json.loads(text)
        except ValueError:
            self.daten = None


class Server:
    """Eine Verbindung zu einem Server. Wird immer nur von einem Faden benutzt."""

    def __init__(self, name, k):
        self.name, self.k = name, k
        self.verbindung = None
        self.frei_ab = 0.0
        self.roh = None
        self.versuche = 3

    def zu(self):
        if self.verbindung:
            with contextlib.suppress(Exception):
                self.verbindung.close()
        self.verbindung = None

    def verbinde(self, name):
        return http.client.HTTPSConnection(name, timeout=self.k["zeitlimit"], context=TLS)

    def _sende(self, verbindung, pfad):
        verbindung.request("GET", pfad, headers={
            "User-Agent": self.k["kennung"], "Accept": "application/json", "Accept-Encoding": "gzip"})
        r = verbindung.getresponse()
        koerper = r.read(50_000_001)
        if len(koerper) > 50_000_000:
            raise OSError("Antwort größer als 50 MB")
        return r.status, r.headers, koerper

    def _frage(self, pfad):
        if self.verbindung is None:
            self.verbindung = self.verbinde(self.name)
        status, kopf, koerper = self._sende(self.verbindung, pfad)
        adresse = f"https://{self.name}{pfad}"
        for _ in range(3):
            if status not in (301, 302, 303, 307, 308) or not kopf.get("Location"):
                break
            adresse = urljoin(adresse, kopf["Location"])
            u = urlsplit(adresse)
            if u.scheme != "https" or u.port not in (None, 443) or not server_gueltig(u.hostname or ""):
                break
            andere = self.verbinde(u.hostname)
            try:
                status, kopf, koerper = self._sende(andere, u.path + (f"?{u.query}" if u.query else ""))
            finally:
                andere.close()
        menge = len(koerper)
        if (kopf.get("Content-Encoding") or "").lower() == "gzip":
            koerper = gzip.decompress(koerper)
        return status, kopf, koerper, menge, adresse

    def hole(self, pfad):
        """Fragt ab, schreibt die Antwort in die Rohdatei und gibt sie zurück."""
        seiten = re.search(r"[?&](max_id|since_id|min_id)=", pfad)
        grund = ""
        for versuch in range(self.versuche):
            pause(self.frei_ab - time.monotonic())
            if ABBRUCH.is_set():
                raise ServerWeg("beendet")
            beginn, uhr = jetzt(), time.monotonic()
            self.frei_ab = uhr + (self.k["abstand_seiten"] if seiten else self.k["abstand"])
            zeile = {"zeit": iso(beginn), "server": self.name, "adresse": f"https://{self.name}{pfad}"}
            try:
                status, kopf, koerper, menge, adresse = self._frage(pfad)
            except (OSError, http.client.HTTPException, EOFError, ValueError, zlib.error) as e:
                self.zu()
                grund = f"{type(e).__name__}: {e}"[:200]
                if self.roh:
                    self.roh.abruf(**zeile, fehler=grund)
                pause(3 + 7 * versuch)
                continue
            text = koerper.decode("utf-8", "replace")
            antwort = Antwort(status, kopf, text)
            if self.roh:
                if adresse != zeile["adresse"]:
                    zeile["endadresse"] = adresse
                zeile.update(status=status, dauer_ms=round((time.monotonic() - uhr) * 1000), empfangen=menge,
                             kopf={n: kopf[n] for n in ("Date", "Link", "X-RateLimit-Remaining") if kopf.get(n)})
                if antwort.daten is None and len(text) > 20000:
                    zeile.update(gekuerzt=True, antwort=text[:20000])
                else:
                    zeile["antwort"] = text
                self.roh.abruf(**zeile)
            if status == 429 or (status == 200 and kopf.get("X-RateLimit-Remaining") in ("0", "1", "2")):
                self.frei_ab = time.monotonic() + self._sperrzeit(kopf)
            if status == 429 or status >= 500:
                grund = f"Status {status}"
                if status >= 500:
                    pause(3 + 7 * versuch)
                continue
            return antwort
        raise ServerWeg(grund)

    @staticmethod
    def _sperrzeit(kopf):
        with contextlib.suppress(Exception):
            return min(max((lies_zeit(kopf["X-RateLimit-Reset"]) - jetzt()).total_seconds(), 5) + 2, 900)
        with contextlib.suppress(Exception):
            return min(max(int(kopf["Retry-After"]), 5), 900)
        return 60


TLS = ssl.create_default_context()


# ---------------------------------------------------------------- Auslesen von Beiträgen

def heimat_des_beitrags(b):
    """Server und Kennung eines Beitrags bei seiner Heimatinstanz, sofern sie wie Mastodon adressiert."""
    m = re.match(r"^https://([^/]+)/(?:users/[^/]+|ap/users/\d+)/statuses/(\d+)$", b.get("uri") or "")
    m = m or re.match(r"^https://([^/]+)/@[^/]+/(\d+)$", b.get("url") or "")
    return (m[1].lower(), m[2]) if m else (None, None)


def konto_kurz(konto):
    """Name und Server eines Kontos nach seiner Profiladresse."""
    server = (urlsplit(konto.get("url") or konto.get("uri") or "").hostname or "").lower()
    name = konto.get("username") or ""
    if not name or not server_gueltig(server):
        return None
    return {"schluessel": f"{name.lower()}@{server}", "name": name, "server": server,
            "follower": max(konto.get("followers_count") or 0, 0), "bot": bool(konto.get("bot"))}


def konto_lesen(text):
    """Schlüssel eines Kontos aus einer Angabe wie @Name@instanz.example, sonst None."""
    m = re.fullmatch(r"@?(\w[\w.-]*)@([^@\s/]+)", text.strip().lower())
    return f"{m[1]}@{m[2]}" if m and server_gueltig(m[2]) else None


def lies_ausgenommene(datei):
    """Konten, die widersprochen haben, eines je Zeile. Die Datei liegt nur im Datenordner. Unlesbare Zeilen ergeben None."""
    if not datei.exists():
        return set()
    zeilen = [z.split("#")[0].strip() for z in datei.read_text(encoding="utf-8").splitlines()]
    return {konto_lesen(z) for z in zeilen if z}


def schlank(b):
    """Nur was für den Zustand gebraucht wird, die ganze Antwort steht in der Rohdatei."""
    konto = b["account"]
    return {"uri": b["uri"], "url": b.get("url"), "created_at": b["created_at"], "language": b.get("language"),
            "account": {n: konto.get(n) for n in ("id", "url", "uri", "username", "followers_count", "bot")}}


def beitraege_in(wert):
    """Findet alle Beiträge in einer beliebig verschachtelten JSON-Struktur."""
    if isinstance(wert, dict):
        if "uri" in wert and isinstance(wert.get("account"), dict):
            yield wert
        else:
            for w in wert.values():
                yield from beitraege_in(w)
    elif isinstance(wert, list):
        for w in wert:
            yield from beitraege_in(w)


# ---------------------------------------------------------------- Sammler

SCHEMA = """
CREATE TABLE IF NOT EXISTS laeufe(id INTEGER PRIMARY KEY, art TEXT, beginn TEXT, ende TEXT, ergebnis TEXT,
  anfragen INT, fehler INT, empfangen INT, datei TEXT, sha256 TEXT, angaben TEXT);
CREATE TABLE IF NOT EXISTS strom(server TEXT PRIMARY KEY, bis TEXT, tief TEXT, wieder REAL DEFAULT 0, meldung TEXT);
CREATE TABLE IF NOT EXISTS messungen(uri TEXT, tag INT, server TEXT, kennung TEXT, faellig REAL, versuche INT DEFAULT 0,
  ergebnis TEXT, gemessen REAL, quelle TEXT, PRIMARY KEY(uri, tag)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS messungen_offen ON messungen(faellig) WHERE ergebnis IS NULL;
CREATE TABLE IF NOT EXISTS konten(schluessel TEXT PRIMARY KEY, server TEXT, kennung TEXT, gruppen TEXT, letzter TEXT,
  tag TEXT DEFAULT '', woche TEXT DEFAULT '', monat TEXT DEFAULT '', wieder REAL DEFAULT 0, status TEXT, folgen TEXT DEFAULT '');
CREATE TABLE IF NOT EXISTS schlagworte(server TEXT, wort TEXT, bis TEXT, tag TEXT DEFAULT '', wieder REAL DEFAULT 0,
  status TEXT, PRIMARY KEY(server, wort));
CREATE TABLE IF NOT EXISTS instanzprobe(server TEXT PRIMARY KEY, woche TEXT DEFAULT '', versuche INT DEFAULT 0,
  wieder REAL DEFAULT 0, status TEXT, zuletzt_da TEXT);
CREATE TABLE IF NOT EXISTS instanzen(server TEXT PRIMARY KEY, woche TEXT DEFAULT '', wieder REAL DEFAULT 0, status TEXT);
CREATE TABLE IF NOT EXISTS gesehen(uri TEXT PRIMARY KEY, schluessel TEXT, sprache TEXT) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS kandidaten(schluessel TEXT PRIMARY KEY, name TEXT, server TEXT, follower INT, bot INT);
CREATE TABLE IF NOT EXISTS ohne_netz(beginn TEXT, ende TEXT, offen INT);
"""


class Sammler:
    def __init__(self, konfig, daten=None):
        self.k = konfig
        self.wurzel = Path(daten or konfig["erhebung"]["daten"]).expanduser().resolve()
        self.start, self.ende = konfig["erhebung"]["start"], konfig["erhebung"]["ende"]
        self.phase = "erhebung" if jetzt() >= self.start else "probe"
        self.basis = self.wurzel / self.phase
        self.heim = konfig["strom"]["heim"]
        self.ausnahmen = set(konfig["ausnahmen"]["nicht_abfragen"])
        self.faelle = set(konfig["faelle"]["instanzen"])
        self.ausgenommen = lies_ausgenommene(self.wurzel / AUSGENOMMEN)
        self.ausgenommen_unklar = None in self.ausgenommen
        self.ausgenommen.discard(None)
        self.empfaenger = self.wurzel / "empfaenger.txt" if konfig["verschluesselung"]["aktiv"] else None
        self.server = {}
        self.kern = set()
        self.db = None
        self.schluss = float("inf")
        self.netz_weg = None

    # ---- Rahmen

    def pruefe_platz(self, einhaengepunkt):
        if einhaengepunkt and not os.path.ismount(einhaengepunkt):
            raise Hinweis(f"{einhaengepunkt} ist nicht eingehängt, es wird nichts erhoben")
        if not self.wurzel.is_dir():
            raise Hinweis(f"{self.wurzel} gibt es nicht")
        frei = shutil.disk_usage(self.wurzel).free / 1e9
        if frei < self.k["erhebung"]["mindestens_frei_gb"]:
            raise Hinweis(f"nur noch {frei:.1f} GB frei, es wird nichts erhoben")

    def pruefe_schluessel(self):
        """Ohne brauchbaren öffentlichen Schlüssel wird nichts erhoben, statt unverschlüsselt zu schreiben."""
        if not self.empfaenger:
            return
        if not self.empfaenger.is_file():
            raise Hinweis(f"{self.empfaenger} fehlt, es wird nichts erhoben")
        a = starte_age("-R", self.empfaenger, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        meldung = a.communicate()[1].decode(errors="replace").strip()
        if a.returncode:
            raise Hinweis(f"Verschlüsseln geht nicht, es wird nichts erhoben. {meldung}")

    def oeffne(self, nur_lesen=False):
        datei = self.basis / "zustand.sqlite"
        if nur_lesen:
            if not datei.exists():
                raise Hinweis(f"In {self.basis} wurde noch nichts erhoben")
            self.db = sqlite3.connect(f"{datei.as_uri()}?mode=ro", uri=True)
        else:
            self.basis.mkdir(exist_ok=True)
            self.db = sqlite3.connect(datei)
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.executescript(SCHEMA)
            if "folgen" not in [z[1] for z in self.db.execute("PRAGMA table_info(konten)")]:
                self.db.execute("ALTER TABLE konten ADD COLUMN folgen TEXT DEFAULT ''")
        self.db.row_factory = sqlite3.Row

    @contextlib.contextmanager
    def allein(self):
        with open(self.wurzel / "sperre", "w") as f:
            try:
                fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise Hinweis("Es läuft bereits ein Lauf") from None
            yield

    def raeume_reste_auf(self):
        """Dateien eines abgewürgten Laufs bleiben erhalten, bekommen aber einen eindeutigen Namen."""
        for teil in self.basis.glob("rohdaten/*/*.teil"):
            teil.rename(teil.with_name(teil.stem + ".abgewuergt.gz"))
        for teil in self.basis.glob("rohdaten/*/*.teil.age"):
            teil.rename(teil.with_name(teil.name.removesuffix(".teil.age") + ".abgewuergt.gz.age"))

    def an(self, name, roh):
        s = self.server.setdefault(name, Server(name, self.k["abruf"]))
        s.roh, s.versuche = roh, 3
        return s

    def pruefe_netz(self):
        """Prüft Netz und Uhr anhand der Heimatinstanz."""
        try:
            a = self.an(self.heim, None).hole("/api/v1/timelines/public?limit=1")
        except ServerWeg as e:
            if ABBRUCH.is_set():
                return
            raise KeinNetz(str(e)) from None
        with contextlib.suppress(TypeError, ValueError):
            abstand = abs((parsedate_to_datetime(a.kopf["Date"]) - jetzt()).total_seconds())
            if abstand > 120:
                raise Hinweis(f"Die Uhr geht um {abstand:.0f} Sekunden falsch, es wird nichts erhoben")

    def netz_da(self):
        """Unterscheidet mitten im Lauf einen Ausfall des eigenen Netzes von dem einzelner Server."""
        try:
            self.pruefe_netz()
        except KeinNetz as e:
            self.netz_weg = str(e)
        return self.netz_weg is None

    @contextlib.contextmanager
    def lauf(self, art):
        """Ein Lauf: Rohdatei und Zustand werden gemeinsam gültig, erst die Datei, dann der Zustand."""
        roh = Rohdatei(self.basis, art, self.empfaenger)
        roh.zeile({"lauf": art, "beginn": iso(roh.beginn), "programm": f"data-collector {VERSION}",
                   "stand": STAND, "python": sys.version.split()[0], "phase": self.phase})
        angaben = collections.OrderedDict()
        ergebnis = "fertig"
        try:
            yield roh, angaben
        except BaseException as e:
            self.db.rollback()
            ergebnis = f"abgebrochen: {type(e).__name__}: {e}"[:300]
            raise
        finally:
            try:
                datei, summe = roh.schliesse(ergebnis == "fertig")
            except BaseException:
                self.db.rollback()
                raise
            text = ", ".join(f"{n}: {w}" for n, w in angaben.items())
            self.db.execute("INSERT INTO laeufe(art,beginn,ende,ergebnis,anfragen,fehler,empfangen,datei,sha256,angaben)"
                            " VALUES(?,?,?,?,?,?,?,?,?,?)", (art, iso(roh.beginn), iso(jetzt()), ergebnis,
                            roh.anfragen, roh.fehler, roh.empfangen, datei, summe, text))
            self.db.commit()
            print(f"{art}: {ergebnis}, {roh.anfragen} Anfragen, {roh.empfangen / 1e6:.1f} MB, {text}", flush=True)

    def je_server(self, arbeit, aufgabe, roh):
        """Verteilt Arbeit auf Server, je Server ein Faden. Liefert (server, ergebnisse, fehler)."""
        def eins(name, posten):
            s, fertig = self.an(name, roh), []
            try:
                for p in posten:
                    if ABBRUCH.is_set() or time.monotonic() > self.schluss:
                        break
                    fertig.append((p, aufgabe(s, p)))
                return name, fertig, None
            except ServerWeg as e:
                return name, fertig, str(e)
            except Exception as e:  # Eine unerwartete Antwort eines Servers darf die anderen nicht aufhalten.
                return name, fertig, f"unerwartete Antwort, {type(e).__name__}: {e}"[:200]
            finally:
                s.zu()
        with ThreadPoolExecutor(self.k["abruf"]["gleichzeitige_server"]) as pool:
            reihenfolge = sorted(arbeit.items(), key=lambda x: -len(x[1]))
            for f in as_completed([pool.submit(eins, n, p) for n, p in reihenfolge]):
                yield f.result()

    # ---- Was ist fällig?

    def strom_faellig(self):
        """Server mit dem Zeitpunkt, bis zu dem zurückgelesen wird."""
        nun = jetzt()
        if nun >= self.ende + timedelta(hours=self.k["strom"]["tief_stunden"]):
            return {}
        takt = self.k["strom"]["alle_stunden"] * 3600
        beginn_takt = datetime.fromtimestamp(nun.timestamp() // takt * takt, UTC)
        stand = {z["server"]: z for z in self.db.execute("SELECT * FROM strom")}
        erster = self.start if self.phase == "erhebung" else nun - timedelta(hours=takt / 3600 + 1)
        faellig = {}
        for name in [self.heim, *self.k["strom"]["instanzen"]]:
            z = stand.get(name)
            bis = lies_zeit(z["bis"]) if z and z["bis"] else None
            if (bis and bis >= beginn_takt) or (z and z["wieder"] > time.time()):
                continue
            seit = bis - timedelta(hours=self.k["strom"]["ueberlappung_stunden"]) if bis else erster
            tief = name == self.heim and (not z or z["tief"] != f"{nun:%Y-%m-%d}")
            if tief:
                seit = min(seit, nun - timedelta(hours=self.k["strom"]["tief_stunden"]))
            if self.phase == "erhebung":
                seit = max(seit, self.start)
            faellig[name] = (seit, tief)
        return faellig

    def messungen_faellig(self):
        return self.db.execute("SELECT uri,tag,server,kennung,versuche FROM messungen WHERE ergebnis IS NULL"
                               " AND faellig<=? ORDER BY faellig LIMIT 20000", (time.time(),)).fetchall()

    def konten_faellig(self, spalte):
        if self.phase == "erhebung" and jetzt() >= self.ende:
            return []
        wert = {"tag": self.tag, "folgen": self.tag, "woche": self.woche, "monat": self.monat}[spalte]()
        nur = " AND (' '||gruppen||' ' LIKE '% kern %' OR ' '||gruppen||' ' LIKE '% fall %')" if spalte in ("monat", "folgen") else ""
        return self.db.execute(f"SELECT * FROM konten WHERE {spalte}<>? AND wieder<=?{nur} ORDER BY schluessel",
                               (wert, time.time())).fetchall()

    def instanzen_faellig(self):
        for name in {self.heim, *self.k["strom"]["instanzen"],
                     *(z[0] for z in self.db.execute("SELECT DISTINCT server FROM konten"))}:
            self.db.execute("INSERT OR IGNORE INTO instanzen(server) VALUES(?)", (name,))
        self.db.commit()
        if self.phase == "erhebung" and jetzt() >= self.ende:
            return []
        return self.db.execute("SELECT server FROM instanzen WHERE woche<>? AND wieder<=?",
                               (self.woche(), time.time())).fetchall()

    @staticmethod
    def tag():
        return f"{jetzt():%Y-%m-%d}"

    def schlagworte_faellig(self):
        k = self.k["schlagworte"]
        for server in k["instanzen"]:
            for wort in (w for gruppe in k["gruppen"].values() for w in gruppe):
                self.db.execute("INSERT OR IGNORE INTO schlagworte(server,wort) VALUES(?,?)", (server, wort))
        self.db.commit()
        if self.phase == "erhebung" and jetzt() >= self.ende:
            return []
        return self.db.execute("SELECT * FROM schlagworte WHERE tag<>? AND wieder<=?", (self.tag(), time.time())).fetchall()

    def instanzprobe_faellig(self):
        if self.phase == "erhebung" and jetzt() >= self.ende:
            return []
        return self.db.execute("SELECT * FROM instanzprobe WHERE woche<>? AND wieder<=?", (self.woche(), time.time())).fetchall()

    @staticmethod
    def monat():
        return f"{jetzt():%Y-%m}"

    @staticmethod
    def woche():
        return f"{jetzt():%G-W%V}"

    # ---- Zeitleisten

    def zeitleiste(self, s, auftrag):
        """Liest eine Zeitleiste rückwärts bis zum gewünschten Zeitpunkt."""
        seit, weg = auftrag
        gefunden, letzte = [], None
        while True:
            a = s.hole(f"/api/v1/timelines/{weg}"
                       + (f"&max_id={quote(letzte)}" if letzte else ""))
            if a.status != 200 or not isinstance(a.daten, list):
                return gefunden, f"Status {a.status}"
            gefunden += [schlank(b) for b in a.daten]
            # Nachgeladene alte Beiträge stehen mit altem Datum zwischen neuen. Schluss ist erst, wenn die ganze Seite alt ist.
            if not a.daten or max(lies_zeit(b["created_at"]) for b in a.daten) < seit:
                return gefunden, None
            letzte = a.daten[-1]["id"]

    def strom(self, faellig):
        with self.lauf("strom") as (roh, angaben):
            beginn, neu, fehler = roh.beginn, 0, []
            # Zeitleisten werden immer ganz gelesen, auch wenn die Laufzeit überschritten ist.
            alte, self.schluss = self.schluss, float("inf")
            arbeit = {n: [(seit, "public?limit=40" + ("" if n == self.heim else "&local=true"))]
                      for n, (seit, _) in faellig.items()}
            anzahl = 0
            for name, fertig, weg in self.je_server(arbeit, self.zeitleiste, roh):
                meldung = weg or (fertig[0][1][1] if fertig else "nicht gelesen")
                for _, (beitraege, _) in fertig:
                    anzahl += len(beitraege)
                    neu += self.verbuche(name, beitraege)
                self.db.execute("INSERT OR IGNORE INTO strom(server) VALUES(?)", (name,))
                if meldung and ABBRUCH.is_set():
                    fehler.append(name)
                    continue
                if meldung:
                    fehler.append(f"{name} ({meldung})")
                    self.db.execute("UPDATE strom SET meldung=?, wieder=? WHERE server=?",
                                    (meldung, time.time() + 3600, name))
                    continue
                self.db.execute("UPDATE strom SET bis=?, meldung=NULL WHERE server=?", (iso(beginn), name))
                if faellig[name][1]:
                    self.db.execute("UPDATE strom SET tief=? WHERE server=?", (f"{beginn:%Y-%m-%d}", name))
            self.schluss = alte
            angaben.update({"Instanzen": f"{len(faellig) - len(fehler)} von {len(faellig)}", "Beiträge": anzahl,
                            "zur Nachmessung": neu})
            if fehler:
                angaben["ohne Erfolg"] = " ".join(sorted(fehler))

    def verbuche(self, name, beitraege):
        neu = 0
        for b in beitraege:
            if self.phase == "probe":
                self.merke_kandidat(b)
            konto = konto_kurz(b["account"])
            eigenes = name in self.faelle and konto and konto["server"] == name
            if eigenes:
                self.trage_ein(konto["schluessel"], name, b["account"]["id"], ["fall"])
            if name == self.heim or eigenes:
                neu += self.merke_vor(b, self.k["nachmessung"]["tage"], "strom" if name == self.heim else "fall")
        return neu

    def trage_ein(self, schluessel, server, kennung, gruppen):
        """Nimmt ein Konto in die tägliche Abfrage auf oder ergänzt seine Gruppen."""
        if schluessel in self.ausgenommen:
            return
        z = self.db.execute("SELECT gruppen FROM konten WHERE schluessel=?", (schluessel,)).fetchone()
        if not z:
            self.db.execute("INSERT INTO konten(schluessel,server,kennung,gruppen) VALUES(?,?,?,?)",
                            (schluessel, server, str(kennung), " ".join(gruppen)))
        elif fehlt := [g for g in gruppen if g not in z["gruppen"].split()]:
            self.db.execute("UPDATE konten SET gruppen=? WHERE schluessel=?", (" ".join([z["gruppen"], *fehlt]), schluessel))

    def merke_vor(self, b, tage, quelle):
        """Merkt einen Beitrag zur Nachmessung vor. Mehrfach gefundene Beiträge werden einmal gemessen."""
        erstellt = lies_zeit(b["created_at"]).timestamp()
        if self.phase == "erhebung" and not self.start.timestamp() <= erstellt < self.ende.timestamp():
            return 0
        server, kennung = heimat_des_beitrags(b)
        grund, neu = None, 0
        konto = konto_kurz(b.get("account") or {})
        if konto and konto["schluessel"] in self.ausgenommen:
            grund = "widersprochen"
        elif not server or not server_gueltig(server):
            grund = "keine Mastodon-Adresse"
        elif server in self.ausnahmen:
            grund = "ausgenommen"
        for i, tag in enumerate(tage):
            # Beim ersten Lesen in den Probetagen stehen auch Wochen alte Beiträge da. Längst überfällige Messungen entfallen.
            if self.phase == "probe" and erstellt + tag * 86400 < time.time() - 86400:
                continue
            ergebnis = grund
            # Kommt ein Beitrag so spät, dass schon die nächste Messung ansteht, entfällt diese.
            if not grund and i + 1 < len(tage) and time.time() > erstellt + (tage[i + 1] - 1) * 86400:
                ergebnis = "zu spät eingetroffen"
            neu += self.db.execute("INSERT OR IGNORE INTO messungen(uri,tag,server,kennung,faellig,ergebnis,quelle)"
                                   " VALUES(?,?,?,?,?,?,?)", (b["uri"], tag, server, kennung, erstellt + tag * 86400,
                                                              ergebnis, quelle)).rowcount
        # Ein Teil der Beiträge des Kerns und der Fälle wird viel später noch einmal gemessen. Die Auswahl hängt nur an der Adresse.
        spaet, teil = self.k["nachmessung"]["spaet"], self.k["nachmessung"]["spaet_jeder"]
        if quelle == "kern" and not grund and int(hashlib.sha256(b["uri"].encode()).hexdigest(), 16) % teil == 0:
            if self.phase == "erhebung" or time.time() < erstellt + spaet * 86400:
                neu += self.db.execute("INSERT OR IGNORE INTO messungen(uri,tag,server,kennung,faellig,quelle) VALUES(?,?,?,?,?,?)",
                                       (b["uri"], spaet, server, kennung, erstellt + spaet * 86400, quelle)).rowcount
        return neu

    def merke_kandidat(self, b):
        konto = konto_kurz(b["account"])
        if not konto:
            return
        self.db.execute("INSERT OR IGNORE INTO gesehen VALUES(?,?,?)", (b["uri"], konto["schluessel"], b.get("language") or ""))
        self.db.execute("INSERT INTO kandidaten VALUES(:schluessel,:name,:server,:follower,:bot) ON CONFLICT(schluessel)"
                        " DO UPDATE SET follower=max(follower,excluded.follower), bot=excluded.bot", konto)

    # ---- Schlagworte

    def schlagworte(self, faellig):
        nun, tief = jetzt(), timedelta(hours=self.k["strom"]["tief_stunden"])
        with self.lauf("schlagworte") as (roh, angaben):
            arbeit, wer = collections.defaultdict(list), collections.defaultdict(list)
            for z in faellig:
                seit = (lies_zeit(z["bis"]) if z["bis"] else nun) - tief
                if self.phase == "erhebung":
                    seit = max(seit, self.start) if z["bis"] else self.start
                arbeit[z["server"]].append((seit, f"tag/{quote(z['wort'])}?limit=40"))
                wer[z["server"]].append(z)
            anzahl, neu, zaehler, ausfaelle, tag = 0, 0, collections.Counter(), [], f"{nun:%Y-%m-%d}"
            for name, fertig, weg in self.je_server(arbeit, self.zeitleiste, roh):
                for z, (_, (beitraege, meldung)) in zip(wer[name], fertig):
                    anzahl += len(beitraege)
                    for b in beitraege:
                        neu += self.merke_vor(b, self.k["nachmessung"]["tage"][-1:], "schlagwort")
                    zaehler[meldung or "gelesen"] += 1
                    self.db.execute("UPDATE schlagworte SET tag=?, status=?, bis=coalesce(?,bis) WHERE server=? AND wort=?",
                                    (tag, meldung or "gelesen", None if meldung else iso(nun), name, z["wort"]))
                if weg and weg != "beendet":
                    ausfaelle.append((name, weg))
            self.vertage("schlagworte", ausfaelle)
            angaben.update({"fällig": len(faellig), "Beiträge": anzahl, "zur Nachmessung": neu, **zaehler})

    # ---- Nachmessung

    @staticmethod
    def seitenweise(s, pfad, hoechstens):
        """Folgt den Verweisen auf weitere Seiten. Gibt den Status der ersten Seite zurück."""
        erster = None
        for _ in range(hoechstens):
            a = s.hole(pfad)
            erster = erster or a.status
            m = re.search(r'<([^>]+)>;\s*rel="next"', a.kopf.get("Link") or "")
            if not m or a.status != 200 or not a.daten:
                break
            u = urlsplit(m[1])
            pfad = f"{u.path}?{u.query}"
        return erster

    def messe(self, s, z):
        a = s.hole(f"/api/v1/statuses/{z['kennung']}")
        if a.status in (404, 410):
            return "nicht mehr da"
        if a.status != 200 or not isinstance(a.daten, dict):
            return f"kein Zugang ({a.status})"
        if a.daten.get("uri") != z["uri"]:
            return "andere Adresse"
        for feld, weg in (("reblogs_count", "reblogged_by"), ("favourites_count", "favourited_by")):
            if a.daten.get(feld):
                self.seitenweise(s, f"/api/v1/statuses/{z['kennung']}/{weg}?limit=80", self.k["nachmessung"]["seiten"])
        if a.daten.get("replies_count"):
            verlauf = s.hole(f"/api/v1/statuses/{z['kennung']}/context")
            konto = konto_kurz(a.daten.get("account") or {})
            if konto and konto["schluessel"] in self.kern:
                self.dank(s, a.daten, verlauf.daten)
        return "fertig"

    def dank(self, s, beitrag, verlauf):
        """Wer die direkten Antworten auf einen Beitrag favorisiert hat. Der eigene Server kennt die Favoriten seiner Konten."""
        folgende = verlauf.get("descendants") if isinstance(verlauf, dict) else None
        antworten = [b for b in folgende or [] if b.get("in_reply_to_id") == beitrag["id"] and b.get("favourites_count")
                     and (b.get("account") or {}).get("id") != beitrag["account"]["id"]
                     and (konto_kurz(b.get("account") or {}) or {"schluessel": None})["schluessel"] not in self.ausgenommen]
        for b in antworten[:self.k["nachmessung"]["antworten"]]:
            s.hole(f"/api/v1/statuses/{quote(str(b['id']))}/favourited_by?limit=80")

    def nachmessung(self, faellig):
        self.kern = {z[0] for z in self.db.execute("SELECT schluessel FROM konten WHERE ' '||gruppen||' ' LIKE '% kern %'"
                                                   " OR ' '||gruppen||' ' LIKE '% fall %'")}
        with self.lauf("nachmessung") as (roh, angaben):
            arbeit = collections.defaultdict(list)
            for z in faellig:
                arbeit[z["server"]].append(z)
            zaehler, ausfaelle = collections.Counter(), []
            for name, fertig, weg in self.je_server(arbeit, self.messe, roh):
                for z, ergebnis in fertig:
                    zaehler[ergebnis] += 1
                    self.db.execute("UPDATE messungen SET ergebnis=?, gemessen=? WHERE uri=? AND tag=?",
                                    (ergebnis, time.time(), z["uri"], z["tag"]))
                if weg and weg != "beendet":
                    ausfaelle.append(arbeit[name][len(fertig):])
            for posten in ausfaelle if ausfaelle and self.netz_da() else ():
                for z in posten:
                    zaehler["später erneut" if z["versuche"] < 3 else "unerreichbar"] += 1
                    self.db.execute("UPDATE messungen SET versuche=versuche+1, faellig=?, ergebnis=? WHERE uri=? AND tag=?",
                                    (time.time() + 6 * 3600, None if z["versuche"] < 3 else "unerreichbar", z["uri"], z["tag"]))
            angaben["fällig"] = len(faellig)
            angaben.update(zaehler.most_common())

    # ---- Panel

    def lade_panel(self):
        datei = self.wurzel / "panel" / "panel.json"
        if not datei.exists():
            return False
        inhalt = json.loads(datei.read_text(encoding="utf-8"))
        for server in inhalt["instanzprobe"]["server"]:
            self.db.execute("INSERT OR IGNORE INTO instanzprobe(server) VALUES(?)", (server,))
        for konto in inhalt["konten"]:
            self.trage_ein(konto["schluessel"], konto["server"], konto["kennung"], konto["gruppen"])
        self.db.commit()
        return True

    def nimm_aus(self):
        """Konten, die widersprochen haben, aus der täglichen Abfrage nehmen und ihre offenen Nachmessungen streichen."""
        for schluessel in sorted(self.ausgenommen):
            name, server = schluessel.split("@")
            z = self.db.execute("SELECT kennung FROM konten WHERE schluessel=?", (schluessel,)).fetchone()
            anfang = [f"https://{server}/users/{name}/"] + ([f"https://{server}/ap/users/{z['kennung']}/"] if z else [])
            for a in anfang:
                self.db.execute("UPDATE messungen SET ergebnis='widersprochen' WHERE ergebnis IS NULL AND server=?"
                                " AND lower(substr(uri,1,?))=?", (server, len(a), a))
            self.db.execute("DELETE FROM konten WHERE schluessel=?", (schluessel,))
        self.db.commit()

    def eintraege(self, s, z):
        """Alle neuen Einträge eines Kontos, Antworten und Boosts eingeschlossen."""
        erster = self.start if self.phase == "erhebung" else jetzt() - timedelta(days=1)
        kern = {"kern", "fall"} & set(z["gruppen"].split())
        neuester, letzte, eigene, n = None, None, [], 0
        for _ in range(100):
            a = s.hole(f"/api/v1/accounts/{quote(z['kennung'])}/statuses?limit=40"
                       + (f"&since_id={quote(z['letzter'])}" if z["letzter"] else "")
                       + (f"&max_id={quote(letzte)}" if letzte else ""))
            if a.status != 200 or not isinstance(a.daten, list):
                return None, 0, [], f"Status {a.status}"
            n += len(a.daten)
            if kern:
                eigene += [schlank(b) for b in a.daten if not b.get("reblog")]
            if a.daten and neuester is None:
                neuester = a.daten[0]["id"]
            if len(a.daten) < 40 or (not z["letzter"] and max(lies_zeit(b["created_at"]) for b in a.daten) < erster):
                return neuester, n, eigene, "da"
            letzte = a.daten[-1]["id"]
        return neuester, n, eigene, "da, gekürzt"

    def panel(self, faellig):
        with self.lauf("panel") as (roh, angaben):
            arbeit = collections.defaultdict(list)
            for z in faellig:
                arbeit[z["server"]].append(z)
            tag, zaehler, eintraege, neu, ausfaelle = self.tag(), collections.Counter(), 0, 0, []
            for name, fertig, weg in self.je_server(arbeit, self.eintraege, roh):
                for z, (neuester, n, eigene, status) in fertig:
                    zaehler[status] += 1
                    eintraege += n
                    neu += sum(self.merke_vor(b, self.k["nachmessung"]["tage"], "kern") for b in eigene)
                    self.db.execute("UPDATE konten SET letzter=coalesce(?,letzter), tag=?, status=? WHERE schluessel=?",
                                    (neuester, tag, status, z["schluessel"]))
                if weg and weg != "beendet":
                    ausfaelle.append((name, weg))
            self.vertage("konten", ausfaelle)
            angaben.update({"fällig": len(faellig), "Einträge": eintraege, "zur Nachmessung": neu, **zaehler})
            if ausfaelle:
                angaben["Server ohne Antwort"] = len(ausfaelle)

    def vertage(self, tabelle, ausfaelle):
        for name, grund in ausfaelle if ausfaelle and self.netz_da() else ():
            self.db.execute(f"UPDATE {tabelle} SET wieder=?, status=? WHERE server=?", (time.time() + 7200, grund, name))

    def profile(self, faellig):
        self.je_konto("profile", "woche", self.woche(), faellig,
                      lambda s, z: s.hole(f"/api/v1/accounts/{quote(z['kennung'])}").status)

    def folgelisten(self, faellig):
        """Wem die Konten des Kerns und der Fälle folgen und wer ihnen folgt, soweit sie es öffentlich zeigen."""
        def lies(s, z):
            # Verborgene Listen kommen leer an. Das Profil direkt davor nennt die Zahl der Verbindungen.
            s.hole(f"/api/v1/accounts/{quote(z['kennung'])}")
            return [self.seitenweise(s, f"/api/v1/accounts/{quote(z['kennung'])}/{was}?limit=80", self.k["panel"]["folgeseiten"])
                    for was in ("following", "followers")][0]
        self.je_konto("folgelisten", "monat", self.monat(), faellig, lies)

    def folgen(self, faellig):
        """Die neuesten Einträge beider Folgelisten, damit neues Folgen auf den Tag genau eingegrenzt ist."""
        def lies(s, z):
            return [s.hole(f"/api/v1/accounts/{quote(z['kennung'])}/{was}?limit={self.k['panel']['neue_folgen']}").status
                    for was in ("following", "followers")][0]
        self.je_konto("folgen", "folgen", self.tag(), faellig, lies)

    def je_konto(self, art, spalte, wert, faellig, lies):
        with self.lauf(art) as (roh, angaben):
            arbeit = collections.defaultdict(list)
            for z in faellig:
                arbeit[z["server"]].append(z)
            zaehler, ausfaelle = collections.Counter(), []
            for name, fertig, weg in self.je_server(arbeit, lies, roh):
                for z, status in fertig:
                    zaehler[f"Status {status}"] += 1
                    self.db.execute(f"UPDATE konten SET {spalte}=? WHERE schluessel=?", (wert, z["schluessel"]))
                if weg and weg != "beendet":
                    ausfaelle.append((name, weg))
            self.vertage("konten", ausfaelle)
            angaben.update({"fällig": len(faellig), **zaehler})

    def nodeinfo(self, s, z):
        """Software und Nutzungszahlen eines beliebigen Fediverse-Servers. Ausfälle sind hier ein Befund."""
        s.versuche = 1
        a = s.hole("/.well-known/nodeinfo")
        verweise = a.daten.get("links") if isinstance(a.daten, dict) else None
        ziele = [v["href"] for v in verweise or [] if isinstance(v, dict) and "nodeinfo" in str(v.get("rel")) and v.get("href")]
        if not ziele:
            return f"keine Angaben (Status {a.status})"
        u = urlsplit(ziele[-1])
        name = (u.hostname or "").lower()
        if u.scheme != "https" or not server_gueltig(name) or name in self.ausnahmen:
            return "keine brauchbare Adresse"
        t = s
        if name != s.name:
            t = Server(name, self.k["abruf"])
            t.roh, t.versuche = s.roh, 1
        try:
            a = t.hole(u.path + (f"?{u.query}" if u.query else ""))
        finally:
            if t is not s:
                t.zu()
        return "da" if a.status == 200 and isinstance(a.daten, dict) and a.daten.get("software") else f"keine Angaben (Status {a.status})"

    def probe_instanzen(self, faellig):
        with self.lauf("instanzprobe") as (roh, angaben):
            woche, zaehler, weg_ = self.woche(), collections.Counter(), []
            for name, fertig, weg in self.je_server({z["server"]: [z] for z in faellig}, self.nodeinfo, roh):
                if weg == "beendet" or not (fertig or weg):
                    continue
                z = next(z for z in faellig if z["server"] == name) if not fertig else fertig[0][0]
                status = fertig[0][1] if fertig else weg
                if status == "da":
                    self.db.execute("UPDATE instanzprobe SET woche=?, versuche=0, status=?, zuletzt_da=? WHERE server=?",
                                    (woche, status, iso(jetzt()), name))
                else:
                    weg_.append((z, status))
                zaehler["da" if status == "da" else "nicht da"] += 1
            # Drei Versuche an verschiedenen Tagen, dann gilt der Server in dieser Woche als nicht erreichbar.
            for z, status in weg_ if weg_ and self.netz_da() else ():
                fertig = z["versuche"] >= 2
                self.db.execute("UPDATE instanzprobe SET versuche=?, wieder=?, status=?, woche=? WHERE server=?",
                                (0 if fertig else z["versuche"] + 1, time.time() + 86400, status[:200],
                                 woche if fertig else z["woche"], z["server"]))
            angaben.update({"fällig": len(faellig), **zaehler})

    @staticmethod
    def verzeichnis(s):
        """Öffentliches Profilverzeichnis einer Instanz. Findet auch Konten, die nur antworten oder boosten."""
        konten = []
        for seite in range(100):
            a = s.hole(f"/api/v1/directory?local=true&order=new&limit=80&offset={seite * 80}")
            if a.status != 200 or not isinstance(a.daten, list) or not a.daten:
                break
            konten += [{n: k.get(n) for n in ("id", "url", "uri", "username", "followers_count", "bot")} for k in a.daten]
        return konten

    def instanzen(self, faellig):
        wege = ("/api/v2/instance", "/api/v1/instance", "/api/v1/instance/activity",
                "/api/v1/instance/extended_description", "/api/v1/instance/terms_of_service",
                "/api/v1/instance/domain_blocks", "/robots.txt")
        with self.lauf("instanzen") as (roh, angaben):
            woche, ausfaelle, gut = self.woche(), [], 0
            arbeit = {z["server"]: wege + (("/api/v1/instance/peers",) if z["server"] == self.heim else ()) for z in faellig}
            for name in self.faelle & set(arbeit):
                arbeit[name] += ("Verzeichnis",)
            neu = self.db.execute("SELECT count(*) FROM konten").fetchone()[0]
            for name, fertig, weg in self.je_server(arbeit,
                                                    lambda s, pfad: self.verzeichnis(s) if pfad == "Verzeichnis"
                                                    else s.hole(pfad).status, roh):
                if len(fertig) == len(arbeit[name]):
                    gut += 1
                    for k in fertig[-1][1] if fertig[-1][0] == "Verzeichnis" else ():
                        konto = konto_kurz(k)
                        if konto and konto["server"] == name:
                            self.trage_ein(konto["schluessel"], name, k["id"], ["fall"])
                    self.db.execute("UPDATE instanzen SET woche=?, status=? WHERE server=?",
                                    (woche, f"Status {fertig[0][1]}", name))
                elif weg and weg != "beendet":
                    ausfaelle.append((name, weg))
            self.vertage("instanzen", ausfaelle)
            angaben.update({"fällig": len(faellig), "abgefragt": gut,
                            "neue Konten": self.db.execute("SELECT count(*) FROM konten").fetchone()[0] - neu})

    # ---- Ein Durchgang

    def durchgang(self):
        self.raeume_reste_auf()
        self.nimm_aus()
        hat_panel = self.lade_panel()
        if self.phase == "erhebung" and not hat_panel:
            print("ACHTUNG: Es gibt noch kein Panel, bitte data-collector auslosen ausführen", flush=True)
        self.schluss = time.monotonic() + self.k["abruf"]["laufzeit_minuten"] * 60
        aufgaben = ((self.messungen_faellig, self.nachmessung), (self.schlagworte_faellig, self.schlagworte),
                    (lambda: self.konten_faellig("tag"), self.panel),
                    (lambda: self.konten_faellig("folgen"), self.folgen), (lambda: self.konten_faellig("woche"), self.profile),
                    (lambda: self.konten_faellig("monat"), self.folgelisten), (self.instanzen_faellig, self.instanzen),
                    (self.instanzprobe_faellig, self.probe_instanzen))
        ganz, anteil = self.schluss, self.k["abruf"]["laufzeit_minuten"] * 60 * 0.4
        geprueft = False
        try:
            for suche, tue in ((self.strom_faellig, self.strom), *aufgaben):
                if ABBRUCH.is_set() or time.monotonic() > ganz:
                    break
                # Keine Aufgabe darf den anderen die ganze Laufzeit nehmen.
                self.schluss = min(ganz, time.monotonic() + anteil)
                faellig = suche()
                if not faellig:
                    continue
                if not geprueft:
                    self.pruefe_netz()
                    if ABBRUCH.is_set():
                        break
                    self.db.execute("UPDATE ohne_netz SET offen=0, ende=? WHERE offen=1", (iso(jetzt()),))
                    self.db.commit()
                    geprueft = True
                tue(faellig)
                if self.netz_weg:
                    raise KeinNetz(self.netz_weg)
            if not geprueft and not ABBRUCH.is_set():
                print("Nichts fällig", flush=True)
        except KeinNetz as e:
            self.db.rollback()
            if not self.db.execute("UPDATE ohne_netz SET ende=? WHERE offen=1", (iso(jetzt()),)).rowcount:
                self.db.execute("INSERT INTO ohne_netz VALUES(?,?,1)", (iso(jetzt()), iso(jetzt())))
            self.db.commit()
            print(f"Kein Netz ({e}), der nächste Lauf holt es nach", flush=True)

    # ---- Auslosung

    def kandidaten(self):
        """Alle bekannten Konten mit der Sprache, in der sie überwiegend schreiben."""
        alle = {}
        def dazu(quelle, schluessel, name, server, follower, bot, sprachen):
            k = alle.setdefault(schluessel, {"schluessel": schluessel, "name": name, "server": server,
                                             "follower": 0, "bot": False, "sprachen": collections.Counter(),
                                             "beitraege": {"erste_erhebung": 0, "probetage": 0, "ohne_sprachangabe": 0}})
            k["follower"], k["bot"] = max(k["follower"], follower), bool(bot)
            k["sprachen"].update(sprachen)
            k["beitraege"][quelle] += sum(sprachen.values())
            k["beitraege"]["ohne_sprachangabe"] += sprachen.get("", 0)
        for datei in sorted((self.wurzel / "panel" / "kandidaten").glob("*.json.gz")):
            with gzip.open(datei, "rt", encoding="utf-8") as f:
                for k in json.load(f):
                    dazu("erste_erhebung", k["schluessel"], k["name"], k["server"], k["follower"], k["bot"], k["sprachen"])
        probe = self.wurzel / "probe" / "zustand.sqlite"
        if probe.exists():
            db = sqlite3.connect(f"{probe.as_uri()}?mode=ro", uri=True)
            sprachen = collections.defaultdict(dict)
            for schluessel, sprache, n in db.execute("SELECT schluessel,sprache,count(*) FROM gesehen GROUP BY 1,2"):
                sprachen[schluessel][sprache] = n
            for z in db.execute("SELECT schluessel,name,server,follower,bot FROM kandidaten"):
                dazu("probetage", *z, sprachen[z[0]])
            db.close()
        for k in alle.values():
            k["sprachen"].pop("", None)
            k["sprache"] = min(k["sprachen"], key=lambda s: (-k["sprachen"][s], s)) if k["sprachen"] else ""
        return {n: k for n, k in alle.items() if server_gueltig(k["server"]) and k["server"] not in self.ausnahmen
                and n not in self.ausgenommen}

    def pruefe_konto(self, s, k):
        a = s.hole(f"/api/v1/accounts/lookup?acct={quote(k['name'])}")
        d = a.daten
        if a.status != 200 or not isinstance(d, dict) or not d.get("id"):
            return f"nicht gefunden (Status {a.status})"
        if (d.get("username") or "").lower() != k["name"].lower():
            return "anderes Konto"
        if d.get("moved"):
            return "umgezogen"
        if d.get("suspended"):
            return "gesperrt"
        a = s.hole(f"/api/v1/accounts/{quote(str(d['id']))}/statuses?limit=1")
        if a.status != 200 or not isinstance(a.daten, list):
            return f"Einträge nicht lesbar (Status {a.status})"
        return self.konto_eintrag(k, d)

    @staticmethod
    def konto_eintrag(k, d):
        return {"schluessel": k["schluessel"], "name": k["name"], "server": k["server"], "kennung": str(d["id"]),
                "sprache": k["sprache"], "bot": bool(d.get("bot")), "follower": max(d.get("followers_count") or 0, 0),
                "gruppen": []}

    def finde_betreiber(self, geprueft, roh):
        """Kontaktkonten der beteiligten Instanzen. Ergänzt geprueft und gibt die Schlüssel zurück."""
        server = {self.heim, *self.k["strom"]["instanzen"], *(k["server"] for k in geprueft.values() if k["gruppen"])}
        gefunden = []
        for name, fertig, _ in self.je_server({n: ["/api/v2/instance"] for n in server}, lambda s, pfad: s.hole(pfad), roh):
            a = fertig[0][1] if fertig else None
            d = ((a.daten.get("contact") or {}).get("account") or {}) if a and isinstance(a.daten, dict) else {}
            k = konto_kurz(d) if d.get("id") else None
            if not k or k["server"] != name:
                continue
            eintrag = geprueft.setdefault(k["schluessel"], self.konto_eintrag({**k, "sprache": ""}, d))
            eintrag["gruppen"].append("betreiber")
            gefunden.append(k["schluessel"])
        return gefunden

    def lose_instanzen(self, alle, roh):
        """Zieht Server aus allen, die die Heimatinstanz kennt. Aufgenommen wird, wer jetzt antwortet."""
        p = self.k["panel"]
        a = self.an(self.heim, roh).hole("/api/v1/instance/peers")
        herkunft = f"Liste bekannter Server von {self.heim}"
        rahmen = a.daten if a.status == 200 and isinstance(a.daten, list) else None
        if not rahmen:
            rahmen, herkunft = [k["server"] for k in alle.values()], "Server der Kandidaten"
        rahmen = sorted({n.lower() for n in rahmen if isinstance(n, str) and server_gueltig(n.lower())} - self.ausnahmen)
        reihe = sorted(rahmen, key=lambda n: hashlib.sha256(f"{p['startwert']}:{n}".encode()).hexdigest())
        da, i, status = [], 0, {}
        while len(da) < p["instanzprobe"] and i < len(reihe):
            stapel = reihe[i:i + max(50, int((p["instanzprobe"] - len(da)) * 1.3))]
            for name, fertig, weg in self.je_server({n: [None] for n in stapel}, self.nodeinfo, roh):
                status[name] = fertig[0][1] if fertig else f"antwortet nicht ({weg})"
            if ABBRUCH.is_set():
                raise Hinweis("Auslosung beendet, es wurde kein Panel geschrieben")
            self.pruefe_netz()
            da += [n for n in stapel if status[n] == "da"]
            i += len(stapel)
            print(f"  Instanzen: {min(len(da), p['instanzprobe'])} von {p['instanzprobe']} nach {i} geprüften Servern", flush=True)
        return {"herkunft": herkunft, "rahmen": len(rahmen), "geprueft": i, "server": sorted(da[:p["instanzprobe"]]),
                "verworfen": {n: w for n, w in sorted(status.items()) if w != "da"}}

    def losen(self, ersetzen=False):
        ordner = self.wurzel / "panel"
        ziel = ordner / "panel.json"
        if ziel.exists() and (not ersetzen or (self.wurzel / "erhebung" / "zustand.sqlite").exists()):
            raise Hinweis(f"{ziel} gibt es schon. Vor dem Start der Erhebung lässt es sich mit --ersetzen neu auslosen")
        p, alle = self.k["panel"], self.kandidaten()
        liste = [{**alle[n], "sprachen": dict(sorted(alle[n]["sprachen"].items()))} for n in sorted(alle)]
        text = json.dumps(liste, ensure_ascii=False)
        los = lambda k: hashlib.sha256(f"{p['startwert']}:{k['schluessel']}".encode()).hexdigest()
        gruppen = {"deutsch": [k for k in liste if k["sprache"] == "de"], "andere": [k for k in liste if k["sprache"] != "de"]}
        ohne = sum(not k["sprache"] for k in liste)
        print(f"Kandidaten: {len(gruppen['deutsch'])} deutschsprachig, {len(gruppen['andere'])} andere, davon {ohne} ohne Sprachangabe", flush=True)
        geprueft, verworfen = {}, {}
        self.pruefe_netz()
        with self.lauf("auslosung") as (roh, angaben):
            def pruefe(konten):
                arbeit = collections.defaultdict(list)
                for k in konten:
                    if k["schluessel"] not in geprueft and k["schluessel"] not in verworfen:
                        arbeit[k["server"]].append(k)
                for name, fertig, weg in self.je_server(arbeit, self.pruefe_konto, roh):
                    for k, ergebnis in fertig:
                        (geprueft if isinstance(ergebnis, dict) else verworfen)[k["schluessel"]] = ergebnis
                    for k in arbeit[name][len(fertig):]:
                        verworfen[k["schluessel"]] = f"Server antwortet nicht ({weg})"
                if ABBRUCH.is_set():
                    raise Hinweis("Auslosung beendet, es wurde kein Panel geschrieben")
                self.pruefe_netz()
            for gruppe, konten in gruppen.items():
                reihe, da, i = sorted(konten, key=los), [], 0
                while len(da) < p[gruppe] and i < len(reihe):
                    stapel = reihe[i:i + max(50, int((p[gruppe] - len(da)) * 1.2))]
                    pruefe(stapel)
                    da += [geprueft[k["schluessel"]] for k in stapel if k["schluessel"] in geprueft]
                    i += len(stapel)
                    print(f"  {gruppe}: {min(len(da), p[gruppe])} von {p[gruppe]} nach {i} geprüften Konten", flush=True)
                for k in da[:p[gruppe]]:
                    k["gruppen"].append(f"panel-{gruppe}")
                angaben[f"Panel {gruppe}"] = min(len(da), p[gruppe])
                n = p[f"top_{gruppe}"]
                vorn = sorted(konten, key=lambda k: (-k["follower"], k["schluessel"]))[:n * 4]
                pruefe(vorn)
                top = sorted((geprueft[k["schluessel"]] for k in vorn if k["schluessel"] in geprueft),
                             key=lambda k: (-k["follower"], k["schluessel"]))[:n]
                for k in top:
                    k["gruppen"].append(f"top-{gruppe}")
                angaben[f"Top {gruppe}"] = len(top)
                # Zum Kern gehören die zuerst gelosten Konten, die kein Bot sind.
                kern = [k for k in da[:p[gruppe]] if not k["bot"]][:p[f"kern_{gruppe}"]]
                for k in kern:
                    k["gruppen"].append("kern")
                angaben[f"Kern {gruppe}"] = len(kern)
            angaben["verworfen"] = len(verworfen)
            betreiber = self.finde_betreiber(geprueft, roh)
            angaben["Betreiberkonten"] = len(betreiber)
            probe = self.lose_instanzen(alle, roh)
            angaben["Instanzprobe"] = len(probe["server"])
        ordner.mkdir(exist_ok=True)
        with gzip.open(ordner / "kandidatenliste.json.gz", "wt", encoding="utf-8") as f:
            f.write(text)
        ergebnis = {"zeit": iso(jetzt()), "startwert": p["startwert"], "programm": f"data-collector {VERSION}", "stand": STAND,
                    "kandidaten": {**{g: len(k) for g, k in gruppen.items()}, "andere ohne Sprachangabe": ohne},
                    "kandidatenliste_sha256": hashlib.sha256(text.encode()).hexdigest(),
                    "instanzprobe": probe,
                    "konten": sorted((k for k in geprueft.values() if k["gruppen"]), key=lambda k: k["schluessel"]),
                    "verworfen": dict(sorted(verworfen.items()))}
        neu = ziel.with_suffix(".neu")
        neu.write_text(json.dumps(ergebnis, ensure_ascii=False, indent=1), encoding="utf-8")
        os.replace(neu, ziel)
        if ersetzen:
            self.db.execute("DELETE FROM konten WHERE ' '||gruppen||' ' NOT LIKE '% fall %'")
            self.db.execute("UPDATE konten SET gruppen='fall'")
            self.db.execute("DELETE FROM instanzprobe")
            self.db.commit()
        print(f"Panel geschrieben: {len(ergebnis['konten'])} verschiedene Konten in {ziel}")
        for g in ("deutsch", "andere"):
            if angaben[f"Panel {g}"] < p[g]:
                print(f"ACHTUNG: für {g} reichen die Kandidaten nicht, es fehlen {p[g] - angaben[f'Panel {g}']}")

    # ---- Übersicht

    def maengel(self):
        """Was Aufmerksamkeit braucht. Die Texte enthalten keine wechselnden Zahlen, die Wache vergleicht sie."""
        nun, liste = jetzt(), []
        stand = {z["server"]: z["bis"] for z in self.db.execute("SELECT server, bis FROM strom")}
        for n in [self.heim, *self.k["strom"]["instanzen"]]:
            if n not in stand:
                liste.append(f"{n} noch nie gelesen")
            elif not stand[n] or nun - lies_zeit(stand[n]) > timedelta(hours=12):
                liste.append(f"{n} seit mehr als 12 Stunden nicht gelesen")
        if self.phase == "erhebung" and not (self.wurzel / "panel" / "panel.json").exists():
            liste.append("Es gibt noch kein Panel")
        letzte = [z[0] for z in self.db.execute("SELECT ergebnis FROM laeufe ORDER BY id DESC LIMIT 3")]
        if len(letzte) == 3 and "fertig" not in letzte:
            liste.append("Die letzten drei Läufe sind abgebrochen")
        n = self.db.execute("SELECT count(*) FROM messungen WHERE ergebnis IS NULL AND faellig<?", (time.time() - 86400,)).fetchone()[0]
        if n > 1000:
            liste.append("Die Nachmessung ist mehr als einen Tag im Rückstand")
        gestern = f"{nun - timedelta(days=1):%Y-%m-%d}"
        n, alle = self.db.execute("SELECT coalesce(sum(tag<>'' AND tag<? AND status LIKE 'da%'),0), count(*) FROM konten", (gestern,)).fetchone()
        if n > alle / 20:
            liste.append("Die täglichen Konten sind mehr als einen Tag im Rückstand")
        sicherung = self.sicherung()
        if sicherung and nun - lies_zeit(sicherung.get("zuletzt") or sicherung["begonnen"]) > timedelta(days=2):
            liste.append("Seit mehr als zwei Tagen ist keine Sicherung gelungen")
        if sicherung and (sicherung.get("frei") or 1e12) < 30e9:
            liste.append("In der Nextcloud wird der Platz für die Sicherung knapp")
        if self.ausgenommen_unklar:
            liste.append("Die Liste der ausgenommenen Konten hat unlesbare Zeilen")
        if shutil.disk_usage(self.wurzel).free / 1e9 < 4 * self.k["erhebung"]["mindestens_frei_gb"]:
            liste.append("Der Speicherplatz wird knapp")
        return liste

    def sicherung(self):
        """Stand der Sicherung, None ohne eingerichtete Sicherung."""
        datei = self.wurzel / SICHERUNG
        return json.loads(datei.read_text(encoding="utf-8")) if datei.exists() else None

    def zeige_stand(self):
        nun = jetzt()
        alter = lambda t: f"vor {(nun - lies_zeit(t)).total_seconds() / 3600:.1f} Std." if t else "nie"
        print(f"Phase: {self.phase} (Erhebung {self.start:%d.%m.%Y} bis {self.ende:%d.%m.%Y}), Daten in {self.basis}")
        dateien = [d for e in ("gz", "gz.age") for d in self.basis.glob(f"rohdaten/*/*.{e}")]
        zu = sum(d.suffix == ".age" for d in dateien)
        print(f"Rohdaten: {len(dateien)} Dateien, davon {zu} verschlüsselt, {sum(d.stat().st_size for d in dateien) / 1e6:.0f} MB, "
              f"frei: {shutil.disk_usage(self.basis).free / 1e9:.0f} GB")
        print("\nZeitleisten")
        for z in self.db.execute("SELECT * FROM strom ORDER BY server<>?, server", (self.heim,)):
            print(f"  {z['server']:22}{alter(z['bis']):>16}  {z['meldung'] or ''}")
        print("\nNachmessung")
        for tag in [*self.k["nachmessung"]["tage"], self.k["nachmessung"]["spaet"]]:
            werte = self.db.execute("SELECT coalesce(ergebnis, CASE WHEN faellig<=? THEN 'fällig' ELSE 'noch nicht fällig' END) e,"
                                    " count(*) n FROM messungen WHERE tag=? GROUP BY 1 ORDER BY 2 DESC", (time.time(), tag))
            print(f"  nach {tag} {'Tag' if tag == 1 else 'Tagen'}: " + (", ".join(f"{z['e']} {z['n']}" for z in werte) or "noch nichts"))
        n, heute = self.db.execute("SELECT count(*), coalesce(sum(tag=?),0) FROM schlagworte", (self.tag(),)).fetchone()
        print(f"\nSchlagworte: {n} Abfragen am Tag, heute (UTC) erledigt: {heute}")
        n, da = self.db.execute("SELECT count(*), coalesce(sum(status='da'),0) FROM instanzprobe").fetchone()
        print(f"Instanzprobe: {n} Server, zuletzt erreichbar: {da}")
        n, heute = self.db.execute("SELECT count(*), coalesce(sum(tag=?),0) FROM konten", (self.tag(),)).fetchone()
        print(f"Konten: {n} in täglicher Abfrage, heute (UTC) gelesen: {heute}")
        for z in self.db.execute("SELECT server, count(*) n FROM konten WHERE ' '||gruppen||' ' LIKE '% fall %' GROUP BY 1"):
            print(f"  davon Fall {z['server']}: {z['n']}")
        if self.ausgenommen:
            print(f"  nach Widerspruch ausgenommen: {len(self.ausgenommen)}")
        print("\nLetzte Läufe")
        for z in self.db.execute("SELECT * FROM laeufe WHERE id IN (SELECT max(id) FROM laeufe GROUP BY art) ORDER BY id"):
            print(f"  {z['art']:12}{alter(z['beginn']):>16}  {z['anfragen']} Anfragen, {(z['empfangen'] or 0) / 1e6:.1f} MB, {z['ergebnis']}")
            print(f"  {'':12}{z['angaben']}")
        seit = iso(nun - timedelta(days=1))
        summe = self.db.execute("SELECT count(*), sum(anfragen), sum(fehler), sum(empfangen), sum(ergebnis<>'fertig')"
                                " FROM laeufe WHERE beginn>=?", (seit,)).fetchone()
        print(f"\nLetzte 24 Stunden: {summe[0]} Läufe, {summe[1] or 0} Anfragen, davon {summe[2] or 0} mit Fehler, "
              f"{(summe[3] or 0) / 1e6:.0f} MB empfangen, {summe[4] or 0} Läufe abgebrochen")
        for z in self.db.execute("SELECT * FROM ohne_netz ORDER BY beginn DESC LIMIT 5"):
            print(f"Ohne Netz: {z['beginn']} bis {'jetzt' if z['offen'] else z['ende']}")
        mahnungen = self.maengel()
        print("\n" + ("\n".join(f"ACHTUNG: {m}" for m in mahnungen) or "Alles auf dem Laufenden"))
        return bool(mahnungen)


# ---------------------------------------------------------------- Einzelbefehle

@contextlib.contextmanager
def rohdaten_lesen(datei, schluessel=None):
    """Öffnet eine Rohdatei zum Lesen, verschlüsselte mit dem privaten Schlüssel."""
    if datei.suffix != ".age":
        with gzip.open(datei, "rt", encoding="utf-8") as f:
            yield f
        return
    a = starte_age("-d", "-i", schluessel, datei, stdout=subprocess.PIPE)
    try:
        with gzip.open(a.stdout, "rt", encoding="utf-8") as f:
            yield f
    finally:
        a.stdout.close()
        a.wait()
    if a.returncode:
        raise OSError(f"age meldet Fehler bei {datei.name}")


def pruefe_bestand(ordner, schluessel=None):
    """Vergleicht Prüfsummen und liest jede Datei einmal ganz durch, verschlüsselte nur mit Schlüssel."""
    ordner = Path(ordner).expanduser()
    if not (ordner / "pruefsummen").is_dir():
        raise Hinweis(f"In {ordner} gibt es keine Prüfsummen. Gemeint ist der Ordner probe oder erhebung")
    if schluessel and not Path(schluessel).expanduser().is_file():
        raise Hinweis(f"{schluessel} gibt es nicht")
    schluessel = Path(schluessel).expanduser() if schluessel else None
    bekannt, fehlt, falsch, anfragen, verschlossen = set(), [], [], 0, 0
    for liste in sorted((ordner / "pruefsummen").glob("*.sha256")):
        for zeile in liste.read_text(encoding="utf-8").splitlines():
            summe, name = zeile.split("  ", 1)
            bekannt.add(name)
            datei = ordner / name
            if not datei.is_file():
                fehlt.append(name)
                continue
            with open(datei, "rb") as f:
                stimmt = hashlib.file_digest(f, "sha256").hexdigest() == summe
            if datei.suffix == ".age" and not schluessel:
                verschlossen += 1
                if not stimmt:
                    falsch.append(name)
                continue
            try:
                with rohdaten_lesen(datei, schluessel) as f:
                    for z in f:
                        anfragen += "adresse" in json.loads(z)
            except (OSError, EOFError, ValueError, zlib.error):
                stimmt = False
            if not stimmt:
                falsch.append(name)
    fremd = [d.relative_to(ordner).as_posix() for e in ("", ".age") for d in ordner.glob(f"rohdaten/*/*.jsonl.gz{e}")
             if d.relative_to(ordner).as_posix() not in bekannt]
    print(f"{len(bekannt)} Dateien mit Prüfsumme, {anfragen} Anfragen darin")
    if verschlossen:
        print(f"{verschlossen} davon verschlüsselt, ohne --schluessel nur die Prüfsumme verglichen")
    for titel, namen in (("Fehlt", fehlt), ("Beschädigt", falsch), ("Ohne Prüfsumme", fremd)):
        for n in namen[:20]:
            print(f"{titel}: {n}")
    print("Bestand in Ordnung" if not (fehlt or falsch or fremd) else
          f"NICHT IN ORDNUNG: {len(fehlt)} fehlen, {len(falsch)} beschädigt, {len(fremd)} ohne Prüfsumme")
    return bool(fehlt or falsch or fremd)


def aus_altbestand(ordner, ausgabe):
    """Zieht die Konten aus JSON-Dateien der ersten Erhebung, als Kandidaten für die Auslosung."""
    gesehen, konten, dateien = set(), {}, 0
    for datei in sorted(Path(ordner).expanduser().rglob("*.json")):
        # Schlagwort-Dateien bleiben außen vor, sie würden die Auslosung thematisch verzerren.
        if not re.match(r"(public_timeline|local_timeline)_", datei.name):
            continue
        try:
            inhalt = json.loads(datei.read_text(encoding="utf-8"))
        except (ValueError, OSError) as e:
            print(f"Übersprungen: {datei.name} ({e})")
            continue
        dateien += 1
        for b in beitraege_in(inhalt):
            k = konto_kurz(b["account"])
            if not k or b["uri"] in gesehen:
                continue
            gesehen.add(b["uri"])
            alt = konten.setdefault(k["schluessel"], {**k, "sprachen": collections.Counter()})
            alt["follower"], alt["bot"] = max(alt["follower"], k["follower"]), k["bot"]
            alt["sprachen"][b.get("language") or ""] += 1
    if not konten:
        raise Hinweis(f"In {ordner} wurden keine Beiträge gefunden")
    ausgabe = Path(ausgabe).expanduser()
    with gzip.open(ausgabe, "wt", encoding="utf-8") as f:
        json.dump([konten[n] for n in sorted(konten)], f, ensure_ascii=False)
    print(f"{dateien} Dateien, {len(gesehen)} Beiträge, {len(konten)} Konten nach {ausgabe}")


def nimm_konto_aus(wurzel, angabe):
    """Trägt ein Konto in die Liste der Widersprüche ein. Wirksam wird sie mit dem nächsten Lauf."""
    datei, konto = wurzel / AUSGENOMMEN, konto_lesen(angabe)
    if not konto:
        raise Hinweis(f"{angabe} ist kein Konto der Form name@instanz")
    if konto in lies_ausgenommene(datei):
        raise Hinweis(f"{konto} ist schon ausgenommen")
    with open(os.open(datei, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600), "a", encoding="utf-8") as f:
        f.write(f"{konto}  # {jetzt():%Y-%m-%d}\n")
    print(f"{konto} wird ab dem nächsten Lauf nicht mehr gezielt abgefragt")


def programmstand():
    """Commit, aus dem das Programm läuft, mit + bei Änderungen."""
    try:
        g = lambda *a: subprocess.run(["git", "-C", str(HIER), *a], capture_output=True, text=True, timeout=10, check=True).stdout.strip()
        return g("rev-parse", "--short", "HEAD") + ("+" if g("status", "--porcelain", "--untracked-files=no") else "")
    except (OSError, subprocess.SubprocessError):
        return "unbekannt"


STAND = "unbekannt"


def main():
    global STAND
    p = argparse.ArgumentParser(prog="data-collector", description=__doc__.split("\n\n")[0])
    p.add_argument("--config", default=HIER / "config.toml", help="andere Einstellungsdatei")
    p.add_argument("--daten", help="anderer Datenordner, etwa zum Ausprobieren")
    b = p.add_subparsers(dest="befehl", required=True)
    b.add_parser("lauf", help="erledigt, was gerade fällig ist")
    b.add_parser("stand", help="zeigt, was erhoben ist und was aussteht")
    x = b.add_parser("auslosen", help="lost das Panel aus")
    x.add_argument("--ersetzen", action="store_true", help="vorhandenes Panel vor dem Start ersetzen")
    x = b.add_parser("pruefen", help="prüft Prüfsummen und Lesbarkeit")
    x.add_argument("ordner")
    x.add_argument("--schluessel", help="Datei mit dem privaten Schlüssel, um auch verschlüsselte Dateien zu lesen")
    x = b.add_parser("ausnehmen", help="nimmt ein Konto nach einem Widerspruch aus der Abfrage")
    x.add_argument("konto", help="name@instanz")
    x = b.add_parser("altbestand", help="zieht Kandidaten aus der ersten Erhebung")
    x.add_argument("ordner")
    x.add_argument("ausgabe")
    a = p.parse_args()
    for s in (signal.SIGTERM, signal.SIGINT):
        signal.signal(s, lambda *_: ABBRUCH.set())
    try:
        if a.befehl == "pruefen":
            return int(pruefe_bestand(a.ordner, a.schluessel))
        if a.befehl == "altbestand":
            return aus_altbestand(a.ordner, a.ausgabe)
        with open(a.config, "rb") as f:
            konfig = tomllib.load(f)
        if a.befehl == "ausnehmen":
            return nimm_konto_aus(Path(a.daten or konfig["erhebung"]["daten"]).expanduser().resolve(), a.konto)
        STAND = programmstand()
        s = Sammler(konfig, a.daten)
        if a.befehl == "stand":
            s.oeffne(nur_lesen=True)
            return int(s.zeige_stand())
        s.pruefe_platz(None if a.daten else konfig["erhebung"]["einhaengepunkt"])
        s.pruefe_schluessel()
        with s.allein():
            s.oeffne()
            if a.befehl == "lauf":
                s.durchgang()
            else:
                s.losen(a.ersetzen)
    except KeinNetz as e:
        print(f"Kein Netz: {e}", file=sys.stderr)
        return 1
    except Hinweis as e:
        print(e, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
