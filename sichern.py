#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-or-later
"""data-collector-sichern: legt die Daten verschlüsselt in einem freigegebenen Ordner einer Nextcloud ab.

Hochgeladen wird, was dort noch fehlt oder sich geändert hat. Was noch nicht verschlüsselt ist, wird es vorher.
Jede Datei wird zurückgelesen und verglichen, erst dann gilt sie als gesichert. Gelöscht wird nichts.
Der Zugang besteht aus zwei Zeilen, dem Link der Freigabe und ihrem Passwort.
"""
import argparse
import base64
import contextlib
import fcntl
import gzip
import hashlib
import http.client
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import time
import tomllib
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from datetime import timedelta
from pathlib import Path
from urllib.parse import quote, unquote, urlsplit

from data_collector import HIER, SICHERUNG, Hinweis, iso, jetzt, lies_zeit, starte_age

SCHEMA = """CREATE TABLE IF NOT EXISTS gesichert(ziel TEXT PRIMARY KEY, quelle TEXT, groesse INT, geaendert INT,
  hochgeladen INT, sha256 TEXT, zeit TEXT)"""
ORDNER = ("rohdaten", "pruefsummen")
DAV = "{DAV:}"
GESTOERT = (OSError, http.client.HTTPException, ET.ParseError)


class Ablage:
    """Ein per Link freigegebener Ordner, angesprochen über WebDAV."""

    def __init__(self, datei, kennung):
        try:
            zeilen = datei.read_text(encoding="utf-8").splitlines()
        except OSError:
            raise Hinweis(f"{datei} ist nicht lesbar. Erwartet werden der Link der Freigabe und ihr Passwort") from None
        m = re.fullmatch(r"(https?://[^/]+(?:/[\w-]+)*?)(?:/index\.php)?/s/(\w+)/?", zeilen[0].strip()) if len(zeilen) > 1 else None
        if not m:
            raise Hinweis(f"In {datei} stehen nicht Link und Passwort")
        self.basis = f"{m[1]}/public.php/dav/files/{m[2]}/"
        self.kopf = {"Authorization": "Basic " + base64.b64encode(f"anonymous:{zeilen[1]}".encode()).decode(),
                     "X-Requested-With": "XMLHttpRequest", "User-Agent": kennung}
        self.da = {""}

    def frage(self, art, pfad, daten=None, **kopf):
        return urllib.request.urlopen(urllib.request.Request(self.basis + quote(pfad), data=daten, method=art,
                                                             headers={**self.kopf, **kopf}), timeout=300)

    def liste(self, pfad, tiefe):
        """Größen aller Dateien in einem Ordner und der freie Platz. Gibt es den Ordner nicht, ist die Liste leer."""
        frage = b'<d:propfind xmlns:d="DAV:"><d:prop><d:getcontentlength/><d:quota-available-bytes/></d:prop></d:propfind>'
        try:
            with self.frage("PROPFIND", pfad, frage, Depth=str(tiefe), **{"Content-Type": "application/xml"}) as a:
                baum = ET.fromstring(a.read())
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return {}, None
            raise
        dateien, frei = {}, None
        for r in baum.iter(f"{DAV}response"):
            name = unquote(urlsplit(r.findtext(f"{DAV}href")).path).rstrip("/").rsplit("/", 1)[-1]
            if laenge := next((e.text for e in r.iter(f"{DAV}getcontentlength") if e.text), None):
                dateien[name] = int(laenge)
            platz = next((e.text for e in r.iter(f"{DAV}quota-available-bytes") if e.text), None)
            if frei is None and platz and int(platz) >= 0:
                frei = int(platz)
        return dateien, frei

    def lege_an(self, ordner):
        if ordner in self.da:
            return
        self.lege_an(ordner.rpartition("/")[0])
        try:
            self.frage("MKCOL", ordner).close()
        except urllib.error.HTTPError as e:
            if e.code != 405:  # 405 heißt, den Ordner gibt es schon.
                raise
        self.da.add(ordner)

    def bringe(self, datei, ziel):
        """Lädt hoch, liest zurück und gibt die Prüfsumme zurück."""
        self.lege_an(ziel.rpartition("/")[0])
        with open(datei, "rb") as f:
            summe = hashlib.file_digest(f, "sha256").hexdigest()
            f.seek(0)
            self.frage("PUT", ziel, f, **{"Content-Length": str(datei.stat().st_size),
                                          "Content-Type": "application/octet-stream"}).close()
        probe = hashlib.sha256()
        with self.frage("GET", ziel) as a:
            while teil := a.read(1 << 20):
                probe.update(teil)
        if probe.hexdigest() != summe:
            raise OSError(f"{ziel} kam verändert zurück")
        return summe


class Sicherung:
    def __init__(self, konfig, daten=None):
        self.wurzel = Path(daten or konfig["erhebung"]["daten"]).expanduser().resolve()
        punkt = None if daten else konfig["erhebung"]["einhaengepunkt"]
        if punkt and not os.path.ismount(punkt) or not self.wurzel.is_dir():
            raise Hinweis(f"{punkt or self.wurzel} ist nicht da, es wird nichts gesichert")
        self.kennung = konfig["abruf"]["kennung"]
        self.empfaenger = self.wurzel / "empfaenger.txt"
        self.eigen = self.wurzel / "sicherung"
        self.datei = self.wurzel / SICHERUNG
        self.z = json.loads(self.datei.read_text(encoding="utf-8")) if self.datei.exists() else {}

    def merke(self, **neu):
        self.z.update(neu)
        teil = self.datei.with_suffix(".neu")
        teil.write_text(json.dumps(self.z, ensure_ascii=False, indent=1), encoding="utf-8")
        os.replace(teil, self.datei)

    def quellen(self):
        """Alle Dateien mit ihrem Namen in der Ablage. Rohdaten zuerst, die Zustandsdatenbanken zuletzt."""
        for phase in ("erhebung", "probe"):
            for teil in ORDNER:
                for d in sorted((self.wurzel / phase / teil).rglob("*")):
                    if d.is_file() and ".teil" not in d.name:
                        offen = teil == "rohdaten" and d.suffix != ".age"
                        yield d, d.relative_to(self.wurzel).as_posix() + (".age" if offen else "")
        for d in [*sorted((self.wurzel / "panel").rglob("*")), *sorted((self.wurzel / "belege").rglob("*")),
                  *(self.wurzel / n for n in ("empfaenger.txt", "ausgenommen.txt"))]:
            if d.is_file():
                yield d, d.relative_to(self.wurzel).as_posix() + ("" if d.suffix == ".age" else ".age")
        for phase in ("erhebung", "probe"):
            if (d := self.wurzel / phase / "zustand.sqlite").exists():
                yield d, f"{phase}/zustand.sqlite.gz.age"

    def faellig(self, quelle, ziel, stand):
        alt = self.db.execute("SELECT groesse, geaendert, zeit FROM gesichert WHERE ziel=?", (ziel,)).fetchone()
        if not alt:
            return True
        if quelle.name == "zustand.sqlite":  # Ändert sich mit jedem Lauf, einmal in der Woche genügt.
            wal = quelle.with_name("zustand.sqlite-wal")
            neu = max(d.stat().st_mtime for d in (quelle, wal) if d.exists())
            return jetzt() - lies_zeit(alt[2]) > timedelta(days=7) and neu > lies_zeit(alt[2]).timestamp()
        return (stand.st_size, stand.st_mtime_ns) != alt[:2]

    def richte_her(self, quelle, ziel):
        """Gibt an, welche Datei hochgeladen wird: die verschlüsselte Quelle selbst oder eine verschlüsselte Fassung."""
        if ziel == quelle.relative_to(self.wurzel).as_posix():
            return quelle
        klar, fertig = quelle, self.eigen / "fertig.age"
        if quelle.name == "zustand.sqlite":
            kopie, klar = self.eigen / "zustand.sqlite", self.eigen / "zustand.sqlite.gz"
            with contextlib.closing(sqlite3.connect(f"{quelle.as_uri()}?mode=ro", uri=True, timeout=60)) as von, \
                    contextlib.closing(sqlite3.connect(kopie)) as nach:
                von.backup(nach)
            with open(kopie, "rb") as a, gzip.open(klar, "wb", compresslevel=6) as b:
                shutil.copyfileobj(a, b, 1 << 20)
        a = starte_age("-R", self.empfaenger, "-o", fertig, klar, stdin=subprocess.DEVNULL, stderr=subprocess.PIPE)
        meldung = a.communicate()[1].decode(errors="replace").strip()
        if a.returncode:
            raise Hinweis(f"{quelle.name} ließ sich nicht verschlüsseln. {meldung}")
        return fertig

    def raeume(self):
        for d in self.eigen.glob("*"):
            if d.name.startswith(("zustand.sqlite", "fertig.age")):
                d.unlink()

    def gleiche_ab(self, ablage):
        """Einmal in der Woche: Was in der Ablage fehlt oder eine andere Größe hat, wird noch einmal hochgeladen."""
        if self.z.get("abgleich") and jetzt() - lies_zeit(self.z["abgleich"]) < timedelta(days=7):
            return
        ordner = {}
        for ziel, groesse in self.db.execute("SELECT ziel, hochgeladen FROM gesichert").fetchall():
            ordner.setdefault(ziel.rpartition("/")[0], {})[ziel.rpartition("/")[2]] = groesse
        weg = []
        for o, soll in sorted(ordner.items()):
            ist = ablage.liste(o, 1)[0]
            weg += [f"{o}/{n}".lstrip("/") for n, g in soll.items() if ist.get(n) != g]
        self.db.executemany("DELETE FROM gesichert WHERE ziel=?", [(w,) for w in weg])
        self.db.commit()
        self.merke(abgleich=iso(jetzt()))
        print(f"Abgleich: {sum(map(len, ordner.values()))} Dateien verglichen, {len(weg)} werden erneut hochgeladen", flush=True)

    def lauf(self, zugang):
        if not self.empfaenger.is_file():
            raise Hinweis(f"{self.empfaenger} fehlt, es wird nichts gesichert")
        ablage = Ablage(zugang, self.kennung)
        self.eigen.mkdir(exist_ok=True)
        with open(self.eigen / "sperre", "w") as sperre:
            try:
                fcntl.flock(sperre, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise Hinweis("Es läuft bereits eine Sicherung") from None
            if not self.z.get("begonnen"):
                self.merke(begonnen=iso(jetzt()))
            with contextlib.closing(sqlite3.connect(self.eigen / "stand.sqlite")) as self.db:
                self.db.execute(SCHEMA)
                try:
                    self.sichere(ablage)
                except urllib.error.HTTPError as e:
                    text = {401: "Der Zugang wird nicht angenommen", 404: "Die Freigabe gibt es nicht mehr",
                            413: "Eine Datei ist der Nextcloud zu groß", 507: "Die Nextcloud ist voll"}.get(e.code, f"Die Nextcloud antwortet mit Status {e.code}")
                    self.merke(fehler=text, fehler_zeit=iso(jetzt()))
                    raise Hinweis(text) from None
                except GESTOERT as e:
                    self.merke(fehler=f"Kein Kontakt: {e}"[:200], fehler_zeit=iso(jetzt()))
                    raise
                finally:
                    self.raeume()

    def sichere(self, ablage):
        self.raeume()
        frei = ablage.liste("", 0)[1]
        self.gleiche_ab(ablage)
        n = menge = 0
        for quelle, ziel in self.quellen():
            stand = quelle.stat()
            if not self.faellig(quelle, ziel, stand):
                continue
            datei = self.richte_her(quelle, ziel)
            for versuch in range(3):
                try:
                    summe = ablage.bringe(datei, ziel)
                    break
                except GESTOERT as e:
                    if versuch == 2 or isinstance(e, urllib.error.HTTPError) and e.code in (401, 404, 413, 507):
                        raise
                    time.sleep(20 * (versuch + 1))
            groesse = datei.stat().st_size
            self.db.execute("INSERT OR REPLACE INTO gesichert VALUES(?,?,?,?,?,?,?)", (ziel, quelle.relative_to(self.wurzel).as_posix(),
                            stand.st_size, stand.st_mtime_ns, groesse, summe, iso(jetzt())))
            self.db.commit()
            n, menge = n + 1, menge + groesse
            if n % 100 == 0:
                print(f"  {n} Dateien, {menge / 1e6:.0f} MB", flush=True)
        alle, bytes_ = self.db.execute("SELECT count(*), coalesce(sum(hochgeladen),0) FROM gesichert").fetchone()
        self.merke(zuletzt=iso(jetzt()), dateien=alle, bytes=bytes_, frei=frei, fehler=None, fehler_zeit=None)
        print(f"Gesichert: {n} neu, {menge / 1e6:.0f} MB. Insgesamt {alle} Dateien, {bytes_ / 1e9:.1f} GB", flush=True)

    def zeige(self):
        if not self.z.get("zuletzt"):
            print("Es gibt noch keine vollständige Sicherung")
        else:
            print(f"Zuletzt vollständig: {lies_zeit(self.z['zuletzt']).astimezone():%d.%m.%Y, %H:%M} Uhr, "
                  f"{self.z['dateien']} Dateien, {self.z['bytes'] / 1e9:.1f} GB")
        if self.z.get("frei") is not None:
            print(f"Frei in der Nextcloud: {self.z['frei'] / 1e9:.0f} GB")
        if self.z.get("fehler"):
            print(f"Letzter Fehler, {lies_zeit(self.z['fehler_zeit']).astimezone():%d.%m.%Y, %H:%M} Uhr: {self.z['fehler']}")
        return int(not self.z.get("zuletzt") or bool(self.z.get("fehler")))


def main():
    p = argparse.ArgumentParser(prog="data-collector-sichern", description=__doc__.split("\n\n")[0])
    p.add_argument("--config", default=HIER / "config.toml", help="andere Einstellungsdatei")
    p.add_argument("--daten", help="anderer Datenordner, etwa zum Ausprobieren")
    p.add_argument("--zugang", type=Path, default=Path("~/.config/data-collector/nextcloud").expanduser(),
                   help="Datei mit dem Link der Freigabe und ihrem Passwort")
    p.add_argument("befehl", nargs="?", default="lauf", choices=("lauf", "stand"),
                   help="lauf: hochladen, was fehlt, stand: zeigen, was gesichert ist")
    a = p.parse_args()
    try:
        with open(a.config, "rb") as f:
            s = Sicherung(tomllib.load(f), a.daten)
        return int((s.zeige() if a.befehl == "stand" else s.lauf(a.zugang)) or 0)
    except Hinweis as e:
        print(e, file=sys.stderr)
    except GESTOERT as e:
        print(f"Kein Kontakt zur Nextcloud, der nächste Lauf macht weiter: {e}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
