#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-or-later
"""data-collector-wache: meldet per Direktnachricht, wenn die Erhebung stockt.

Bei einer Mastodon-Instanz liegt eine geplante Direktnachricht bereit. Jeder Aufruf schiebt sie weiter hinaus.
Fällt der Rechner oder sein Netz aus, verschickt die Instanz sie von selbst. Störungen, die der Rechner
selbst bemerkt, meldet er sofort, dazu einmal in der Woche eine Übersicht.
Der Zugang kommt aus den Umgebungsvariablen MASTODON_INSTANCE und MASTODON_TOKEN und braucht nur write:statuses.
"""
import argparse
import contextlib
import json
import os
import sqlite3
import sys
import tomllib
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import timedelta

from data_collector import HIER, Hinweis, Sammler, iso, jetzt, lies_zeit


class Instanz:
    def __init__(self, kennung):
        self.server = os.environ.get("MASTODON_INSTANCE", "").strip().rstrip("/")
        self.token = os.environ.get("MASTODON_TOKEN", "").strip()
        if not self.server or not self.token:
            raise Hinweis("MASTODON_INSTANCE und MASTODON_TOKEN fehlen")
        self.kennung = kennung

    def sende(self, art, pfad, schluessel=None, **felder):
        kopf = {"Authorization": f"Bearer {self.token}", "User-Agent": self.kennung}
        if schluessel:  # Damit legt eine Wiederholung nach verlorener Antwort nichts doppelt an.
            kopf["Idempotency-Key"] = schluessel
        anfrage = urllib.request.Request(self.server + pfad, urllib.parse.urlencode(felder).encode(), kopf, method=art)
        with urllib.request.urlopen(anfrage, timeout=30) as a:
            return json.load(a)


class Wache:
    def __init__(self, konfig, daten=None):
        self.k = konfig["wache"]
        self.s = Sammler(konfig, daten)
        self.frist = timedelta(hours=self.k["frist_stunden"])
        self.instanz = Instanz(konfig["abruf"]["kennung"])
        self.einhaengepunkt = None if daten else konfig["erhebung"]["einhaengepunkt"]
        self.s.pruefe_platz(self.einhaengepunkt)
        self.datei = self.s.wurzel / "wache.json"
        self.z = json.loads(self.datei.read_text(encoding="utf-8")) if self.datei.exists() else {}
        self.post = self.z.setdefault("ausgang", [])

    def merke(self):
        neu = self.datei.with_suffix(".neu")
        neu.write_text(json.dumps(self.z, ensure_ascii=False, indent=1), encoding="utf-8")
        os.replace(neu, self.datei)

    # ---- Nachrichten

    def schreibe(self, text):
        self.post.append({"schluessel": str(uuid.uuid4()), "text": f"{self.k['an']} {text}"[:490]})
        self.merke()

    def verschicke(self):
        while self.post:
            n = self.post[0]
            self.instanz.sende("POST", "/api/v1/statuses", n["schluessel"], status=n["text"], visibility="direct", language="de")
            print("Verschickt:", n["text"], flush=True)
            del self.post[0]
            self.merke()

    def schiebe(self):
        """Verschiebt die geplante Nachricht. Gibt es sie nicht mehr, wurde sie verschickt."""
        bis = iso(jetzt() + self.frist)
        if self.z.get("geplant"):
            try:
                self.instanz.sende("PUT", f"/api/v1/scheduled_statuses/{self.z['geplant']}", scheduled_at=bis)
                self.z["kontakt"] = iso(jetzt())
                return self.merke()
            except urllib.error.HTTPError as e:
                if e.code != 404:
                    raise
            weg = jetzt() - lies_zeit(self.z["kontakt"])
            self.z["geplant"] = None
            if weg >= self.frist:
                stunden = f"{weg.total_seconds() / 3600:.1f}".replace(".", ",")
                self.schreibe(f"Der Data Collector ist wieder da. Letzter Kontakt davor: {ortszeit(self.z['kontakt'])}, "
                              f"das war vor {stunden} Stunden. Die Zeitleisten werden nachgelesen.")
        if not self.z.get("schluessel"):
            self.z["schluessel"] = str(uuid.uuid4())
            self.merke()
        a = self.instanz.sende("POST", "/api/v1/statuses", self.z["schluessel"], visibility="direct", language="de", scheduled_at=bis,
                               status=f"{self.k['an']} ALARM: Der Data Collector hat sich seit {self.k['frist_stunden']} Stunden nicht gemeldet. "
                                      "Vermutlich fehlt dem Rechner Strom oder Internet. Diese Nachricht hat die Instanz von selbst verschickt.")
        if not a.get("scheduled_at"):
            raise Hinweis("Die Instanz hat die Nachricht nicht geplant, sondern gleich verschickt")
        self.z.update(geplant=a["id"], schluessel=None, kontakt=iso(jetzt()))
        self.merke()

    # ---- Befund

    def befund(self):
        """Was gerade nicht stimmt, ohne wechselnde Zahlen, damit jede Störung nur einmal gemeldet wird."""
        nun, liste = jetzt(), []
        try:
            self.s.pruefe_schluessel()
        except Hinweis as e:
            liste.append(str(e))
        if self.z.get("zurueck") and nun - lies_zeit(self.z["zurueck"]) < timedelta(hours=2):
            return None  # Nach einem Ausfall erst einmal nachlesen lassen.
        beginnt = self.s.phase == "erhebung" and not (self.s.basis / "zustand.sqlite").exists()
        if beginnt:
            if nun - self.s.start > timedelta(hours=1):
                liste.append("Die Erhebung hat noch nicht begonnen")
            return liste
        self.s.oeffne(nur_lesen=True)
        bis = self.s.db.execute("SELECT bis FROM strom WHERE server=?", (self.s.heim,)).fetchone()
        stand = lies_zeit(bis["bis"]) if bis and bis["bis"] else self.s.start if self.s.phase == "erhebung" else None
        stunden = 2 * self.s.k["strom"]["alle_stunden"]
        stockt = stand and nun - stand > timedelta(hours=stunden)
        if stockt:
            liste.append(f"Seit mehr als {stunden} Stunden wurden die Zeitleisten nicht gelesen")
        frisch = self.s.phase == "erhebung" and nun - self.s.start < timedelta(hours=12)
        if stockt or frisch:  # Dann folgen die übrigen Mängel daraus. Schon gemeldete bleiben offen.
            return liste + [m for m in self.s.maengel() if m in self.z.get("stoerungen", [])]
        return liste + self.s.maengel()

    def melde(self, liste):
        if liste is None:
            return
        alt = self.z.get("stoerungen", [])
        neu, vorbei = [m for m in liste if m not in alt], [m for m in alt if m not in liste]
        if not neu and not vorbei:
            return
        self.z["stoerungen"] = liste
        teile = []
        if neu:
            teile.append("STÖRUNG beim Data Collector: " + kurz(neu))
        if vorbei:
            teile.append("Behoben: " + kurz(vorbei))
        if vorbei and not liste:
            teile.append("Es läuft wieder alles.")
        self.schreibe("\n\n".join(teile))

    def beginn(self):
        """Eine Nachricht, sobald alle Zeitleisten im eigentlichen Zeitraum zum ersten Mal gelesen sind."""
        if self.s.phase != "erhebung" or self.z.get("begonnen") or not self.s.db:
            return
        n = self.s.db.execute("SELECT count(*) FROM strom WHERE bis IS NOT NULL").fetchone()[0]
        alle = len({self.s.heim, *self.s.k["strom"]["instanzen"]})
        if n == alle or jetzt() - self.s.start > timedelta(hours=2):
            self.z["begonnen"] = iso(jetzt())
            self.schreibe(f"Die Erhebung läuft. {n} von {alle} Zeitleisten sind zum ersten Mal gelesen.")

    def woche(self):
        """Übersicht am Sonntagabend. Bleibt sie aus, stimmt mit der Wache selbst etwas nicht."""
        hier = jetzt().astimezone()
        woche = f"{hier:%G-W%V}"
        if hier.isoweekday() != 7 or hier.hour < 18 or self.z.get("woche") == woche:
            return
        seit, laeufe, luecken = iso(jetzt() - timedelta(days=7)), [0, 0, 0, 0], []
        for phase in ("probe", "erhebung"):
            datei = self.s.wurzel / phase / "zustand.sqlite"
            if not datei.exists():
                continue
            with contextlib.closing(sqlite3.connect(f"{datei.as_uri()}?mode=ro", uri=True)) as db:
                werte = db.execute("SELECT count(*), sum(anfragen), sum(empfangen), sum(ergebnis<>'fertig') FROM laeufe WHERE beginn>=?", (seit,)).fetchone()
                laeufe = [a + (b or 0) for a, b in zip(laeufe, werte)]
                luecken += db.execute("SELECT beginn, ende FROM ohne_netz WHERE ende>=? ORDER BY beginn", (seit,)).fetchall()
        dauer = f"{sum((lies_zeit(e) - lies_zeit(b)).total_seconds() for b, e in luecken) / 3600:.1f}".replace(".", ",")
        self.z["woche"] = woche
        g = self.s.sicherung() or {}
        gesichert = f"Gesichert: {g['bytes'] / 1e9:.1f} GB, zuletzt {ortszeit(g['zuletzt'])}. ".replace(".", ",", 1) if g.get("zuletzt") else ""
        punkt = lambda n: f"{n:,}".replace(",", ".")
        self.schreibe(f"Data Collector, die letzten sieben Tage: {punkt(laeufe[0])} Läufe, davon {laeufe[3]} abgebrochen, "
                      f"{punkt(laeufe[1])} Anfragen, {punkt(round(laeufe[2] / 1e6))} MB empfangen. "
                      + (f"Ohne Netz: {len(luecken)} Mal, zusammen {dauer} Stunden. " if luecken else "Keine Zeit ohne Netz. ") + gesichert
                      + ("Offene Störungen: " + kurz(self.z["stoerungen"]) if self.z.get("stoerungen") else "Keine Störung offen."))

    # ---- Ablauf

    def runde(self):
        if self.z.get("kontakt") and jetzt() - lies_zeit(self.z["kontakt"]) > self.frist:
            self.z["zurueck"] = iso(jetzt())
        # Verschoben wird zuletzt. Scheitert vorher etwas, kommt nach Ablauf der Frist der Alarm.
        self.melde(self.befund())
        self.beginn()
        self.woche()
        self.verschicke()
        self.schiebe()
        self.verschicke()

    def probealarm(self):
        bis = jetzt() + timedelta(minutes=7)
        a = self.instanz.sende("POST", "/api/v1/statuses", str(uuid.uuid4()), visibility="direct", language="de", scheduled_at=iso(bis),
                               status=f"{self.k['an']} Probealarm vom Data Collector. Diese Nachricht hat die Instanz zur geplanten Zeit von selbst "
                                      "verschickt. So kommt auch der Alarm an, wenn der Rechner ausfällt.")
        if not a.get("scheduled_at"):
            raise Hinweis("Die Instanz hat die Nachricht nicht geplant, sondern gleich verschickt")
        print(f"Probealarm geplant für {ortszeit(iso(bis))}")

    def zeige(self):
        if not self.z.get("geplant"):
            print("Es liegt noch kein Alarm bereit")
            return 1
        kontakt = lies_zeit(self.z["kontakt"])
        print(f"Alarm liegt bereit für {ortszeit(iso(kontakt + self.frist))}, zuletzt verschoben {ortszeit(self.z['kontakt'])}")
        print("Offene Störungen:", "; ".join(self.z.get("stoerungen", [])) or "keine")
        return int(jetzt() - kontakt > timedelta(minutes=30))


def ortszeit(text):
    return f"{lies_zeit(text).astimezone():%d.%m.%Y, %H:%M} Uhr"


def kurz(liste):
    return "; ".join(liste[:4]) + (f"; und {len(liste) - 4} weitere" if len(liste) > 4 else "") + "."


def main():
    p = argparse.ArgumentParser(prog="data-collector-wache", description=__doc__.split("\n\n")[0])
    p.add_argument("--config", default=HIER / "config.toml", help="andere Einstellungsdatei")
    p.add_argument("--daten", help="anderer Datenordner, etwa zum Ausprobieren")
    p.add_argument("befehl", nargs="?", default="runde", choices=("runde", "probealarm", "stand"),
                   help="runde: prüfen und den Alarm verschieben, probealarm: einen Alarm in sieben Minuten auslösen, stand: zeigen, was bereitliegt")
    a = p.parse_args()
    try:
        with open(a.config, "rb") as f:
            konfig = tomllib.load(f)
        if a.befehl == "stand":  # Dafür braucht es keinen Zugang.
            os.environ.setdefault("MASTODON_INSTANCE", "-")
            os.environ.setdefault("MASTODON_TOKEN", "-")
        w = Wache(konfig, a.daten)
        return int({"runde": w.runde, "probealarm": w.probealarm, "stand": w.zeige}[a.befehl]() or 0)
    except urllib.error.HTTPError as e:
        print(f"Die Instanz antwortet mit Status {e.code}: {e.read()[:200].decode(errors='replace')}", file=sys.stderr)
    except OSError as e:
        print(f"Kein Kontakt zur Instanz: {e}", file=sys.stderr)
    except Hinweis as e:
        print(e, file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
