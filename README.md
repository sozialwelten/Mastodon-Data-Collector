# Mastodon Data Collector

Erhebt öffentliche Beiträge aus dem Fediverse über die Mastodon-API und speichert jede Serverantwort unverändert, zusammen mit Adresse, Zeitpunkt und Status der Anfrage. Version 2 ist für eine Erhebung über das ganze Jahr 2027 gebaut und läuft auf einem Raspberry Pi 4. Sie braucht Python ab 3.11 und keine weiteren Pakete.

Die Programme der ersten Erhebung von 2025 und 2026 liegen unverändert unter [erste-erhebung](erste-erhebung).

## Was erhoben wird

**Zeitleisten.** Alle drei Stunden die öffentliche Zeitleiste einer Heimatinstanz und die lokalen Zeitleisten von zwölf weiteren Instanzen. Einmal am Tag wird die Zeitleiste der Heimatinstanz 48 Stunden zurückgelesen, weil Mastodon verspätet eingetroffene Beiträge nach ihrem Erstellungsdatum einsortiert. Öffentliche Zeitleisten enthalten keine Boosts und keine Antworten an andere Konten.

**Nachmessung.** Jeder Beitrag aus der Zeitleiste der Heimatinstanz wird nach einem und nach sieben Tagen dort abgefragt, wo er geschrieben wurde. Erst dort stehen verlässliche Zahlen zu Favoriten, Boosts und Antworten. Dazu kommen die sichtbaren Konten hinter Boosts und Favoriten und der Gesprächsverlauf. Das geht nur bei Servern, die ihre Beiträge wie Mastodon adressieren. Alle übrigen werden mit Grund vermerkt.

**Panel.** 5.000 ausgeloste Konten, je zur Hälfte deutschsprachig und anderssprachig, und je 100 Konten mit den meisten Followern. Gelesen werden täglich alle neuen Einträge samt Antworten und Boosts, wöchentlich das Profil.

**Instanzkennzahlen.** Wöchentlich Angaben, Aktivität und Bedingungen aller beteiligten Instanzen.

Instanzen, die Archivierung oder Forschung ausdrücklich untersagen, stehen unter `[ausnahmen]` in `config.toml` und werden nicht direkt abgefragt.

## Auslosung

Kandidaten sind alle Konten, die in der ersten Erhebung oder in den Probetagen vor dem Start öffentlich geschrieben haben. Ihre Sprache ist die, in der sie dort überwiegend schreiben. Die Reihenfolge ergibt sich aus dem SHA-256-Wert von Startwert und Kontoname und lässt sich damit nachrechnen. Aufgenommen wird der Reihe nach, wer bei der eigenen Instanz lesbar ist. `panel.json` enthält das Ergebnis und zu jedem verworfenen Konto den Grund.

Weil nur Konten in die Auswahl kommen, die in diesen Zeiträumen geschrieben haben, sind aktive Konten stärker vertreten als stille.

## Ablage

```
probe/        Abrufe vor dem Start
erhebung/     Abrufe ab dem Start
  rohdaten/JJJJ-MM-TT/ART_ZEIT.jsonl.gz
  pruefsummen/JJJJ-MM-TT.sha256
  zustand.sqlite
panel/        Kandidaten und Ergebnis der Auslosung
```

Die erste Zeile einer Rohdatei nennt Lauf, Programmversion und Commit, jede weitere steht für eine Anfrage. Das Feld `antwort` enthält den Text, den der Server geschickt hat. Fehlgeschlagene Anfragen stehen mit ihrem Fehler ebenfalls darin. Ausnahme sind Fehlerseiten ohne JSON, die nach 2.000 Zeichen gekürzt und so gekennzeichnet werden. Alle Zeiten sind UTC.

`zustand.sqlite` hält nur fest, was als Nächstes ansteht und welche Läufe es gab. Die Prüfsummen lassen sich im Ordner `erhebung` auch mit `sha256sum -c` prüfen.

Die Rohdaten enthalten personenbezogene Daten und gehören nicht in dieses Repo.

## Verhalten bei Ausfällen

Ein Lauf erledigt, was fällig ist. Fällt das Netz oder der Rechner aus, liest der nächste Lauf ab dem letzten vollständigen Stand weiter. Zeiten ohne Netz werden vermerkt. Ohne eingehängten Datenträger, bei zu wenig Platz oder falsch gehender Uhr wird nichts erhoben.

An jeden Server geht höchstens eine Anfrage gleichzeitig, mit mindestens 1,1 Sekunden Abstand, bei Abrufen mit Seitenangabe 3,1 Sekunden. Sperrzeiten der Server werden eingehalten.

## Einrichten

```bash
./einrichten               # Befehl data-collector und Manpage
./einrichten --zeitplan    # dazu ein Lauf alle zehn Minuten über systemd
```

Datenordner, Zeitraum und Instanzen stehen in `config.toml`.

## Befehle

```bash
data-collector lauf                      # erledigt, was gerade fällig ist
data-collector stand                     # was erhoben ist und was aussteht
data-collector auslosen                  # lost das Panel aus
data-collector pruefen ORDNER            # vergleicht Prüfsummen und liest jede Datei
data-collector altbestand ORDNER DATEI   # Kandidaten aus der ersten Erhebung
data-collector --daten ORDNER lauf       # Ausprobieren in einem anderen Ordner
```

Näheres in `man data-collector`.

## Lizenz

GPL-3.0-or-later, siehe [LICENSE](LICENSE).
