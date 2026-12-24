#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-or-later
"""data-collector: erhebt öffentliche Beiträge aus dem Fediverse über die Mastodon-API.

Jede Serverantwort wird unverändert gespeichert, dazu Adresse, Zeitpunkt und Status.
Ein Lauf erledigt, was gerade fällig ist: Zeitleisten, Nachmessung, Panel, Profile,
Instanzkennzahlen. Fiel der Rechner oder das Netz aus, holt der nächste Lauf das Fehlende nach.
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

class Rohdatei:
    """Schreibt je Anfrage eine JSON-Zeile. Fertig ist die Datei erst nach dem Umbenennen."""

    def __init__(self, basis, art):
        self.basis = basis
        self.beginn = jetzt()
        ordner = basis / "rohdaten" / f"{self.beginn:%Y-%m-%d}"
        ordner.mkdir(parents=True, exist_ok=True)
        stamm = f"{art}_{self.beginn:%Y-%m-%dT%H-%M-%SZ}"
        n = 1
        while any((ordner / f"{stamm}{e}").exists() for e in (".jsonl.gz", ".teil", ".abgebrochen.jsonl.gz")):
            n += 1
            stamm = f"{art}_{self.beginn:%Y-%m-%dT%H-%M-%SZ}_{n}"
        self.ziel = ordner / f"{stamm}.jsonl.gz"
        self.teil = ordner / f"{stamm}.teil"
        self.sperre = threading.Lock()
        self.anfragen = self.fehler = self.empfangen = 0
        self.datei = gzip.open(self.teil, "wt", encoding="utf-8", compresslevel=6)

    def zeile(self, inhalt):
        text = json.dumps(inhalt, ensure_ascii=False, separators=(",", ":"))
        with self.sperre:
            self.datei.write(text + "\n")

    def abruf(self, **felder):
        with self.sperre:
            self.anfragen += 1
            self.empfangen += felder.get("empfangen") or 0
            if felder.get("fehler") or (felder.get("status") or 0) >= 500 or felder.get("status") == 429:
                self.fehler += 1
        self.zeile(felder)

    def schliesse(self, vollstaendig=True):
        self.datei.close()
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
        for versuch in range(3):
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
                if antwort.daten is None and len(text) > 2000:
                    zeile.update(gekuerzt=True, antwort=text[:2000])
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


def schlank(b):
    """Nur was für den Zustand gebraucht wird, die ganze Antwort steht in der Rohdatei."""
    konto = b["account"]
    return {"uri": b["uri"], "url": b.get("url"), "created_at": b["created_at"], "language": b.get("language"),
            "account": {n: konto.get(n) for n in ("url", "uri", "username", "followers_count", "bot")}}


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
  ergebnis TEXT, gemessen REAL, PRIMARY KEY(uri, tag)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS messungen_offen ON messungen(faellig) WHERE ergebnis IS NULL;
CREATE TABLE IF NOT EXISTS konten(schluessel TEXT PRIMARY KEY, server TEXT, kennung TEXT, gruppen TEXT, letzter TEXT,
  tag TEXT DEFAULT '', woche TEXT DEFAULT '', wieder REAL DEFAULT 0, status TEXT);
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
        self.server = {}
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

    def an(self, name, roh):
        s = self.server.setdefault(name, Server(name, self.k["abruf"]))
        s.roh = roh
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
        roh = Rohdatei(self.basis, art)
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
            datei, summe = roh.schliesse(ergebnis == "fertig")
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
        wert = self.tag() if spalte == "tag" else self.woche()
        return self.db.execute(f"SELECT * FROM konten WHERE {spalte}<>? AND wieder<=? ORDER BY schluessel",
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

    @staticmethod
    def woche():
        return f"{jetzt():%G-W%V}"

    # ---- Zeitleisten

    def zeitleiste(self, s, auftrag):
        """Liest eine Zeitleiste rückwärts bis zum gewünschten Zeitpunkt."""
        seit, lokal = auftrag
        gefunden, letzte = [], None
        while True:
            a = s.hole("/api/v1/timelines/public?limit=40" + ("&local=true" if lokal else "")
                       + (f"&max_id={quote(letzte)}" if letzte else ""))
            if a.status != 200 or not isinstance(a.daten, list):
                return gefunden, f"Status {a.status}"
            gefunden += [schlank(b) for b in a.daten]
            if not a.daten or lies_zeit(a.daten[-1]["created_at"]) < seit:
                return gefunden, None
            letzte = a.daten[-1]["id"]

    def strom(self, faellig):
        with self.lauf("strom") as (roh, angaben):
            beginn, neu, fehler = roh.beginn, 0, []
            # Zeitleisten werden immer ganz gelesen, auch wenn die Laufzeit überschritten ist.
            alte, self.schluss = self.schluss, float("inf")
            arbeit = {n: [(seit, n != self.heim)] for n, (seit, _) in faellig.items()}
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
            erstellt = lies_zeit(b["created_at"]).timestamp()
            if self.phase == "probe":
                self.merke_kandidat(b)
            if name != self.heim or (self.phase == "erhebung" and not
                                     self.start.timestamp() <= erstellt < self.ende.timestamp()):
                continue
            server, kennung = heimat_des_beitrags(b)
            grund = None
            if not server or not server_gueltig(server):
                grund = "keine Mastodon-Adresse"
            elif server in self.ausnahmen:
                grund = "ausgenommen"
            tage = self.k["nachmessung"]["tage"]
            for i, tag in enumerate(tage):
                faellig = erstellt + tag * 86400
                ergebnis = grund
                # Kommt ein Beitrag so spät, dass schon die nächste Messung ansteht, entfällt diese.
                if not grund and i + 1 < len(tage) and time.time() > erstellt + (tage[i + 1] - 1) * 86400:
                    ergebnis = "zu spät eingetroffen"
                neu += self.db.execute("INSERT OR IGNORE INTO messungen(uri,tag,server,kennung,faellig,ergebnis)"
                                       " VALUES(?,?,?,?,?,?)", (b["uri"], tag, server, kennung, faellig, ergebnis)).rowcount
        return neu

    def merke_kandidat(self, b):
        konto = konto_kurz(b["account"])
        if not konto:
            return
        self.db.execute("INSERT OR IGNORE INTO gesehen VALUES(?,?,?)", (b["uri"], konto["schluessel"], b.get("language") or ""))
        self.db.execute("INSERT INTO kandidaten VALUES(:schluessel,:name,:server,:follower,:bot) ON CONFLICT(schluessel)"
                        " DO UPDATE SET follower=max(follower,excluded.follower), bot=excluded.bot", konto)

    # ---- Nachmessung

    def messe(self, s, z):
        a = s.hole(f"/api/v1/statuses/{z['kennung']}")
        if a.status in (404, 410):
            return "nicht mehr da"
        if a.status != 200 or not isinstance(a.daten, dict):
            return f"kein Zugang ({a.status})"
        if a.daten.get("uri") != z["uri"]:
            return "andere Adresse"
        for feld, weg in (("reblogs_count", "reblogged_by"), ("favourites_count", "favourited_by")):
            pfad = f"/api/v1/statuses/{z['kennung']}/{weg}?limit=80" if a.daten.get(feld) else None
            for _ in range(self.k["nachmessung"]["seiten"]):
                if not pfad:
                    break
                liste = s.hole(pfad)
                m = re.search(r'<([^>]+)>;\s*rel="next"', liste.kopf.get("Link") or "")
                u = urlsplit(m[1]) if m and liste.status == 200 and liste.daten else None
                pfad = f"{u.path}?{u.query}" if u else None
        if a.daten.get("replies_count"):
            s.hole(f"/api/v1/statuses/{z['kennung']}/context")
        return "fertig"

    def nachmessung(self, faellig):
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
        for konto in json.loads(datei.read_text(encoding="utf-8"))["konten"]:
            self.db.execute("INSERT OR IGNORE INTO konten(schluessel,server,kennung,gruppen) VALUES(?,?,?,?)",
                            (konto["schluessel"], konto["server"], konto["kennung"], " ".join(konto["gruppen"])))
        self.db.commit()
        return True

    def eintraege(self, s, z):
        """Alle neuen Einträge eines Kontos, Antworten und Boosts eingeschlossen."""
        erster = self.start if self.phase == "erhebung" else jetzt() - timedelta(days=1)
        neuester, letzte, n = None, None, 0
        for _ in range(100):
            a = s.hole(f"/api/v1/accounts/{quote(z['kennung'])}/statuses?limit=40"
                       + (f"&since_id={quote(z['letzter'])}" if z["letzter"] else "")
                       + (f"&max_id={quote(letzte)}" if letzte else ""))
            if a.status != 200 or not isinstance(a.daten, list):
                return None, 0, f"Status {a.status}"
            n += len(a.daten)
            if a.daten and neuester is None:
                neuester = a.daten[0]["id"]
            if len(a.daten) < 40 or (not z["letzter"] and lies_zeit(a.daten[-1]["created_at"]) < erster):
                return neuester, n, "da"
            letzte = a.daten[-1]["id"]
        return neuester, n, "da, gekürzt"

    def panel(self, faellig):
        with self.lauf("panel") as (roh, angaben):
            arbeit = collections.defaultdict(list)
            for z in faellig:
                arbeit[z["server"]].append(z)
            tag, zaehler, eintraege, ausfaelle = self.tag(), collections.Counter(), 0, []
            for name, fertig, weg in self.je_server(arbeit, self.eintraege, roh):
                for z, (neuester, n, status) in fertig:
                    zaehler[status] += 1
                    eintraege += n
                    self.db.execute("UPDATE konten SET letzter=coalesce(?,letzter), tag=?, status=? WHERE schluessel=?",
                                    (neuester, tag, status, z["schluessel"]))
                if weg and weg != "beendet":
                    ausfaelle.append((name, weg))
            self.vertage("konten", ausfaelle)
            angaben.update({"fällig": len(faellig), "Einträge": eintraege, **zaehler})
            if ausfaelle:
                angaben["Server ohne Antwort"] = len(ausfaelle)

    def vertage(self, tabelle, ausfaelle):
        for name, grund in ausfaelle if ausfaelle and self.netz_da() else ():
            self.db.execute(f"UPDATE {tabelle} SET wieder=?, status=? WHERE server=?", (time.time() + 7200, grund, name))

    def profile(self, faellig):
        with self.lauf("profile") as (roh, angaben):
            arbeit = collections.defaultdict(list)
            for z in faellig:
                arbeit[z["server"]].append(z)
            woche, zaehler, ausfaelle = self.woche(), collections.Counter(), []
            for name, fertig, weg in self.je_server(
                    arbeit, lambda s, z: s.hole(f"/api/v1/accounts/{quote(z['kennung'])}").status, roh):
                for z, status in fertig:
                    zaehler[f"Status {status}"] += 1
                    self.db.execute("UPDATE konten SET woche=? WHERE schluessel=?", (woche, z["schluessel"]))
                if weg and weg != "beendet":
                    ausfaelle.append((name, weg))
            self.vertage("konten", ausfaelle)
            angaben.update({"fällig": len(faellig), **zaehler})

    def instanzen(self, faellig):
        wege = ("/api/v2/instance", "/api/v1/instance", "/api/v1/instance/activity",
                "/api/v1/instance/extended_description", "/api/v1/instance/terms_of_service")
        with self.lauf("instanzen") as (roh, angaben):
            woche, ausfaelle, gut = self.woche(), [], 0
            for name, fertig, weg in self.je_server({z["server"]: wege for z in faellig},
                                                    lambda s, pfad: s.hole(pfad).status, roh):
                if len(fertig) == len(wege):
                    gut += 1
                    self.db.execute("UPDATE instanzen SET woche=?, status=? WHERE server=?",
                                    (woche, f"Status {fertig[0][1]}", name))
                elif weg and weg != "beendet":
                    ausfaelle.append((name, weg))
            self.vertage("instanzen", ausfaelle)
            angaben.update({"fällig": len(faellig), "abgefragt": gut})

    # ---- Ein Durchgang

    def durchgang(self):
        self.raeume_reste_auf()
        hat_panel = self.lade_panel()
        if self.phase == "erhebung" and not hat_panel:
            print("ACHTUNG: Es gibt noch kein Panel, bitte data-collector auslosen ausführen", flush=True)
        self.schluss = time.monotonic() + self.k["abruf"]["laufzeit_minuten"] * 60
        aufgaben = ((self.messungen_faellig, self.nachmessung), (lambda: self.konten_faellig("tag"), self.panel),
                    (lambda: self.konten_faellig("woche"), self.profile), (self.instanzen_faellig, self.instanzen))
        geprueft = False
        try:
            for suche, tue in ((self.strom_faellig, self.strom), *aufgaben):
                if ABBRUCH.is_set() or time.monotonic() > self.schluss:
                    break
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
        def dazu(schluessel, name, server, follower, bot, sprachen):
            k = alle.setdefault(schluessel, {"schluessel": schluessel, "name": name, "server": server,
                                             "follower": 0, "bot": False, "sprachen": collections.Counter()})
            k["follower"], k["bot"] = max(k["follower"], follower), bool(bot)
            k["sprachen"].update(sprachen)
        for datei in sorted((self.wurzel / "panel" / "kandidaten").glob("*.json.gz")):
            with gzip.open(datei, "rt", encoding="utf-8") as f:
                for k in json.load(f):
                    dazu(k["schluessel"], k["name"], k["server"], k["follower"], k["bot"], k["sprachen"])
        probe = self.wurzel / "probe" / "zustand.sqlite"
        if probe.exists():
            db = sqlite3.connect(f"{probe.as_uri()}?mode=ro", uri=True)
            sprachen = collections.defaultdict(dict)
            for schluessel, sprache, n in db.execute("SELECT schluessel,sprache,count(*) FROM gesehen GROUP BY 1,2"):
                sprachen[schluessel][sprache] = n
            for z in db.execute("SELECT schluessel,name,server,follower,bot FROM kandidaten"):
                dazu(*z, sprachen[z[0]])
            db.close()
        for k in alle.values():
            k["sprachen"].pop("", None)
            k["sprache"] = min(k["sprachen"], key=lambda s: (-k["sprachen"][s], s)) if k["sprachen"] else ""
        return {n: k for n, k in alle.items() if server_gueltig(k["server"]) and k["server"] not in self.ausnahmen}

    @staticmethod
    def pruefe_konto(s, k):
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
        return {"schluessel": k["schluessel"], "name": k["name"], "server": k["server"], "kennung": str(d["id"]),
                "sprache": k["sprache"], "bot": bool(d.get("bot")), "follower": max(d.get("followers_count") or 0, 0),
                "gruppen": []}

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
        print(f"Kandidaten: {len(gruppen['deutsch'])} deutschsprachig, {len(gruppen['andere'])} andere", flush=True)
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
            angaben["verworfen"] = len(verworfen)
        ordner.mkdir(exist_ok=True)
        with gzip.open(ordner / "kandidatenliste.json.gz", "wt", encoding="utf-8") as f:
            f.write(text)
        ergebnis = {"zeit": iso(jetzt()), "startwert": p["startwert"], "programm": f"data-collector {VERSION}", "stand": STAND,
                    "kandidaten": {g: len(k) for g, k in gruppen.items()},
                    "kandidatenliste_sha256": hashlib.sha256(text.encode()).hexdigest(),
                    "konten": sorted((k for k in geprueft.values() if k["gruppen"]), key=lambda k: k["schluessel"]),
                    "verworfen": dict(sorted(verworfen.items()))}
        neu = ziel.with_suffix(".neu")
        neu.write_text(json.dumps(ergebnis, ensure_ascii=False, indent=1), encoding="utf-8")
        os.replace(neu, ziel)
        if ersetzen:
            self.db.execute("DELETE FROM konten")
            self.db.commit()
        print(f"Panel geschrieben: {len(ergebnis['konten'])} verschiedene Konten in {ziel}")
        for g in ("deutsch", "andere"):
            if angaben[f"Panel {g}"] < p[g]:
                print(f"ACHTUNG: für {g} reichen die Kandidaten nicht, es fehlen {p[g] - angaben[f'Panel {g}']}")

    # ---- Übersicht

    def zeige_stand(self):
        nun, mahnungen = jetzt(), []
        alter = lambda t: f"vor {(nun - lies_zeit(t)).total_seconds() / 3600:.1f} Std." if t else "nie"
        print(f"Phase: {self.phase} (Erhebung {self.start:%d.%m.%Y} bis {self.ende:%d.%m.%Y}), Daten in {self.basis}")
        dateien = list(self.basis.glob("rohdaten/*/*.gz"))
        print(f"Rohdaten: {len(dateien)} Dateien, {sum(d.stat().st_size for d in dateien) / 1e6:.0f} MB, "
              f"frei: {shutil.disk_usage(self.basis).free / 1e9:.0f} GB")
        print("\nZeitleisten")
        for z in self.db.execute("SELECT * FROM strom ORDER BY server<>?, server", (self.heim,)):
            print(f"  {z['server']:22}{alter(z['bis']):>16}  {z['meldung'] or ''}")
            if not z["bis"] or nun - lies_zeit(z["bis"]) > timedelta(hours=12):
                mahnungen.append(f"{z['server']} seit mehr als 12 Stunden nicht gelesen")
        da = {z[0] for z in self.db.execute("SELECT server FROM strom")}
        mahnungen += [f"{n} noch nie gelesen" for n in [self.heim, *self.k["strom"]["instanzen"]] if n not in da]
        print("\nNachmessung")
        for tag in self.k["nachmessung"]["tage"]:
            werte = self.db.execute("SELECT coalesce(ergebnis, CASE WHEN faellig<=? THEN 'fällig' ELSE 'noch nicht fällig' END) e,"
                                    " count(*) n FROM messungen WHERE tag=? GROUP BY 1 ORDER BY 2 DESC", (time.time(), tag))
            print(f"  nach {tag} {'Tag' if tag == 1 else 'Tagen'}: " + (", ".join(f"{z['e']} {z['n']}" for z in werte) or "noch nichts"))
        n, heute = self.db.execute("SELECT count(*), coalesce(sum(tag=?),0) FROM konten", (self.tag(),)).fetchone()
        print(f"\nPanel: {n} Konten, heute (UTC) gelesen: {heute}")
        if not n and self.phase == "erhebung":
            mahnungen.append("Es gibt noch kein Panel")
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
        print("\n" + ("\n".join(f"ACHTUNG: {m}" for m in mahnungen) or "Alles auf dem Laufenden"))
        return bool(mahnungen)


# ---------------------------------------------------------------- Einzelbefehle

def pruefe_bestand(ordner):
    """Vergleicht Prüfsummen und liest jede Datei einmal ganz durch."""
    ordner = Path(ordner).expanduser()
    if not (ordner / "pruefsummen").is_dir():
        raise Hinweis(f"In {ordner} gibt es keine Prüfsummen. Gemeint ist der Ordner probe oder erhebung")
    bekannt, fehlt, falsch, anfragen, zeilen = set(), [], [], 0, 0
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
            try:
                with gzip.open(datei, "rt", encoding="utf-8") as f:
                    for z in f:
                        zeilen += 1
                        anfragen += "adresse" in json.loads(z)
            except (OSError, EOFError, ValueError, zlib.error):
                stimmt = False
            if not stimmt:
                falsch.append(name)
    fremd = [d.relative_to(ordner).as_posix() for d in ordner.glob("rohdaten/*/*.jsonl.gz")
             if d.relative_to(ordner).as_posix() not in bekannt]
    print(f"{len(bekannt)} Dateien mit Prüfsumme, {anfragen} Anfragen darin")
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
        if not re.match(r"(public_timeline|local_timeline|hashtag_posts)_", datei.name):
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
    x = b.add_parser("altbestand", help="zieht Kandidaten aus der ersten Erhebung")
    x.add_argument("ordner")
    x.add_argument("ausgabe")
    a = p.parse_args()
    for s in (signal.SIGTERM, signal.SIGINT):
        signal.signal(s, lambda *_: ABBRUCH.set())
    try:
        if a.befehl == "pruefen":
            return int(pruefe_bestand(a.ordner))
        if a.befehl == "altbestand":
            return aus_altbestand(a.ordner, a.ausgabe)
        with open(a.config, "rb") as f:
            konfig = tomllib.load(f)
        STAND = programmstand()
        s = Sammler(konfig, a.daten)
        if a.befehl == "stand":
            s.oeffne(nur_lesen=True)
            return int(s.zeige_stand())
        s.pruefe_platz(None if a.daten else konfig["erhebung"]["einhaengepunkt"])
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
