# Mastodon Data Collector

Erhebt öffentliche Beiträge aus dem Fediverse über die Mastodon-API und speichert jede Serverantwort unverändert, zusammen mit Adresse, Zeitpunkt und Status der Anfrage. Version 2 ist für eine Erhebung über das ganze Jahr 2027 gebaut und läuft auf einem Raspberry Pi 4. Sie braucht Python ab 3.11 und [age](https://age-encryption.org) zum Verschlüsseln, sonst keine weiteren Pakete.

Die Programme der ersten Erhebung von 2025 und 2026 liegen unverändert unter [erste-erhebung](erste-erhebung).

## Worum es geht

Die Erhebung gehört zu einem nicht kommerziellen sozialwissenschaftlichen Vorhaben. Es fragt, was das Fediverse zusammenhält: wie Beiträge weitergegeben und erwidert werden, wer dabei auf wen trifft und wovon die Infrastruktur lebt. Theoretischer Ausgangspunkt ist die Gabentheorie nach Marcel Mauss.

Mehr dazu in öffentlichen Vorträgen:

- [Was hält das Fediverse zusammen? Von der Gabenökonomie zur Frage der Erforschbarkeit](https://media.ccc.de/v/inselchaos2026-110926-was-halt-das-fediv), InselChaos 2026
- [Beyond the Gift Economy: Reciprocity, Infrastructure, and the Fediverse's Bill](https://fair.tube/w/ehWzHf3WtA2zA3jtVgLFYb), FediDay 2026
- [Improving Researchability of the Fediverse](https://fair.tube/w/ug1VCR3HR98HVNx7KGZ8JG), Podiumsdiskussion, FediDay 2026

## Umgang mit den Daten

Abgefragt wird nur, was ohne Anmeldung öffentlich ist. Die Rohdaten werden nicht veröffentlicht. Auswertungen erscheinen ohne Kontonamen und ohne wörtliche Zitate, über die sich Personen finden lassen. Training von Sprachmodellen und kommerzielle Nutzung sind ausgeschlossen.

Instanzen, die Archivierung oder Forschung ausdrücklich untersagen, werden nicht direkt abgefragt. Sie stehen unter `[ausnahmen]` in `config.toml`. Dort steht auch theforkiverse.com, weil diese Instanz am 31.12.2026 schließt. Wer eine Instanz betreibt und dort ebenfalls stehen möchte, kann ein Issue eröffnen oder sich per Mail an sozialwelten@ifwo.eu melden.

## Angaben zum Datenschutz

Verantwortlich ist Michael Karbacher als Einzelperson, ohne Hochschule und ohne Auftrag. Kontakt: sozialwelten@ifwo.eu. Alle Betroffenen einzeln zu benachrichtigen wäre bei dieser Zahl unverhältnismäßig, deshalb stehen die Angaben hier (Art. 14 Abs. 5 lit. b DSGVO).

**Daten.** Kontoname, Profil, öffentliche Beiträge mit Text und Zeitpunkt, Antworten, Boosts, Favoriten und öffentliche Folgelisten. Sie stammen aus den öffentlichen Schnittstellen der Instanzen. Direktnachrichten und Beiträge nur für Follower sind nicht dabei. Öffentliche Beiträge können sensible Angaben enthalten, etwa zu politischer Meinung, Gesundheit oder sexueller Orientierung. Danach wird nicht gesucht, und sie werden keiner Person zugeordnet.

**Rechtsgrundlagen.** Berechtigtes Interesse an wissenschaftlicher Forschung (Art. 6 Abs. 1 lit. f DSGVO). Für sensible Angaben Art. 9 Abs. 2 lit. j DSGVO mit § 27 Abs. 1 BDSG. Für die Kopien der Texte § 60d UrhG. Die Abwägung dazu ist schriftlich festgehalten.

**Empfänger.** Die Daten werden nicht weitergegeben. Sicherungskopien werden nur verschlüsselt bei einem Hosting-Anbieter in der EU abgelegt.

**Löschung.** Texte und Kontonamen werden nach Abschluss der Auswertung gelöscht, spätestens am 31.12.2030. Übernimmt vorher eine Hochschule das Vorhaben, wird die Frist neu geregelt und hier genannt. Erhalten bleiben anonymisierte Ergebnisse, Programm und Dokumentation. Beiträge, die im Fediverse gelöscht wurden, bleiben bis dahin in den verschlüsselten Rohdaten, damit die Erhebung nachprüfbar ist. In der Auswertung werden sie nur gezählt, ihre Texte werden weder ausgewertet noch zitiert.

**Widerspruch und weitere Rechte.** Anfragen zu Auskunft, Berichtigung, Löschung, Einschränkung oder Widerspruch gehen per Mail an sozialwelten@ifwo.eu. Für die Forschung können diese Rechte eingeschränkt sein (§ 27 Abs. 2 BDSG), jede Anfrage wird einzeln geprüft. Nach einem Widerspruch wird das Konto nicht mehr gezielt abgefragt und nicht ausgewertet. Erscheint ein Beitrag weiterhin in einer gelesenen Zeitleiste, bleibt er ungenutzt in den verschlüsselten Rohdaten. Die Liste dieser Konten wird nicht veröffentlicht. Beschwerden nimmt die Berliner Beauftragte für Datenschutz und Informationsfreiheit entgegen.

## Was erhoben wird

**Zeitleisten.** Alle drei Stunden die öffentliche Zeitleiste einer Heimatinstanz und die lokalen Zeitleisten von vierzehn weiteren Instanzen. Einmal am Tag wird die Zeitleiste der Heimatinstanz 48 Stunden zurückgelesen, weil Mastodon verspätet eingetroffene Beiträge nach ihrem Erstellungsdatum einsortiert. Öffentliche Zeitleisten enthalten keine Boosts und keine Antworten an andere Konten.

**Nachmessung.** Jeder Beitrag aus der Zeitleiste der Heimatinstanz wird nach einem und nach sieben Tagen dort abgefragt, wo er geschrieben wurde. Erst dort stehen verlässliche Zahlen zu Favoriten, Boosts und Antworten. Dazu kommen die sichtbaren Konten hinter Boosts und Favoriten und der Gesprächsverlauf. Das geht nur bei Servern, die ihre Beiträge wie Mastodon adressieren. Alle übrigen werden mit Grund vermerkt.

**Panel.** 5.000 ausgeloste Konten, je zur Hälfte deutschsprachig und anderssprachig, und je 100 Konten mit den meisten Followern. Dazu die Kontaktkonten der beteiligten Instanzen. Gelesen werden täglich alle neuen Einträge samt Antworten und Boosts, wöchentlich das Profil.

**Kern.** Die ersten 1.000 gelosten Konten ohne Bots. Bei ihnen werden auch die eigenen Beiträge nach einem und nach sieben Tagen nachgemessen, jeder zehnte noch einmal nach 30 Tagen. Zu den direkten Antworten auf diese Beiträge wird gelesen, wer sie favorisiert hat. Die öffentlichen Folgelisten werden monatlich bis zu 10.000 Einträgen je Richtung gelesen, unmittelbar davor das Profil, und täglich die neuesten 40 Einträge. Damit lässt sich verfolgen, wer wem antwortet, wer erwidert und ob sich beide vorher kannten.

Mastodon nennt für Favoriten und neues Folgen keinen Zeitpunkt. Beides lässt sich nur zwischen zwei Messungen eingrenzen. Verborgene Folgelisten kommen als leere Liste an und sind daran zu erkennen, dass das Profil trotzdem Verbindungen zählt. Abgeschnittene Listen verweisen auf ihrer letzten Seite auf eine weitere.

**Vertiefte Fälle.** Für einzelne Instanzen werden alle Konten gelesen, die dort öffentlich schreiben oder im öffentlichen Verzeichnis stehen, so wie sonst nur der Kern. Damit lässt sich eine Gemeinschaft als Ganzes betrachten. Derzeit gilt das für ifwo.eu, die der Autor selbst betreibt, und für social.anoxinon.de, bei deren Trägerverein er im Vorstand ist. Veröffentlicht werden dazu nur zusammengefasste Zahlen.

**Schlagworte.** Täglich die Beiträge zu Schlagworten aus vier Bereichen: Arbeit, Wirtschaft, Infrastruktur und Gabe. Sie ergänzen den Volltext der übrigen Beiträge und gehen nicht in die Auslosung ein.

**Instanzkennzahlen.** Wöchentlich Angaben, Aktivität, Bedingungen, veröffentlichte Sperrlisten und `robots.txt` aller beteiligten Instanzen, dazu die Liste der Server, die der Heimatinstanz bekannt sind.

**Instanzprobe.** 2.000 ausgeloste Server beliebiger Fediverse-Software, die vor dem Start geantwortet haben. Wöchentlich wird geprüft, ob es sie noch gibt, und wie viele Konten sie melden. Nach drei erfolglosen Versuchen an verschiedenen Tagen gilt ein Server in dieser Woche als nicht erreichbar.

## Auslosung

Kandidaten sind alle Konten, die in der ersten Erhebung oder in den Probetagen vor dem Start in einer der gelesenen Zeitleisten standen. Ihre Sprache ist die, in der sie dort überwiegend schreiben. Zur Gruppe der anderen zählen auch Konten, deren Beiträge keine Sprachangabe tragen. `kandidatenliste.json.gz` nennt zu jedem Konto, wie viele seiner Beiträge aus der ersten Erhebung und aus den Probetagen stammen und wie viele keine Sprachangabe haben. Die Reihenfolge ergibt sich aus dem SHA-256-Wert von Startwert und Kontoname und lässt sich damit nachrechnen. Aufgenommen wird der Reihe nach, wer bei der eigenen Instanz lesbar ist. `panel.json` enthält das Ergebnis und zu jedem verworfenen Konto den Grund. Die Prüfsummen beider Dateien stehen seit dem 31.12.2026, also vor dem Start, unter [pruefsummen](pruefsummen).

Weil nur Konten in die Auswahl kommen, die in diesen Zeiträumen geschrieben haben, sind aktive Konten stärker vertreten als stille. Konten der Instanzen, deren lokale Zeitleiste gelesen wird, haben eine höhere Chance als andere.

## Ablage

```
probe/        Abrufe vor dem Start
erhebung/     Abrufe ab dem Start
  rohdaten/JJJJ-MM-TT/ART_ZEIT.jsonl.gz.age
  pruefsummen/JJJJ-MM-TT.sha256
  zustand.sqlite
panel/        Kandidaten und Ergebnis der Auslosung
empfaenger.txt
ausgenommen.txt    Konten nach einem Widerspruch
wache.json    Stand der Wache
sicherung.json, sicherung/    Stand der Sicherung
```

Rohdaten werden schon beim Schreiben verschlüsselt. Auf dem Rechner, der erhebt, liegt dafür nur der öffentliche Schlüssel. Lesen lassen sie sich allein mit dem privaten Schlüssel, der an einen anderen Ort gehört. Fehlt der öffentliche Schlüssel, wird nichts erhoben. `zustand.sqlite` und `panel/` bleiben unverschlüsselt, weil jeder Lauf sie braucht. Sie enthalten Kontonamen und Adressen von Beiträgen, aber keine Beitragstexte.

Die erste Zeile einer Rohdatei nennt Lauf, Programmversion und Commit, jede weitere steht für eine Anfrage. Das Feld `antwort` enthält den Text, den der Server geschickt hat. Fehlgeschlagene Anfragen stehen mit ihrem Fehler ebenfalls darin. Ausnahme sind Antworten ohne JSON, die nach 20.000 Zeichen gekürzt und so gekennzeichnet werden. Alle Zeiten sind UTC.

`zustand.sqlite` hält nur fest, was als Nächstes ansteht und welche Läufe es gab. Die Prüfsummen lassen sich im Ordner `erhebung` auch mit `sha256sum -c` prüfen.

Die Rohdaten enthalten personenbezogene Daten und gehören nicht in dieses Repo.

## Verhalten bei Ausfällen

Ein Lauf erledigt, was fällig ist. Fällt das Netz oder der Rechner aus, liest der nächste Lauf ab dem letzten vollständigen Stand weiter. Zeiten ohne Netz werden vermerkt. Ohne eingehängten Datenträger, bei zu wenig Platz oder falsch gehender Uhr wird nichts erhoben.

An jeden Server geht höchstens eine Anfrage gleichzeitig, mit mindestens 1,1 Sekunden Abstand, bei Abrufen mit Seitenangabe 3,1 Sekunden. Sperrzeiten der Server werden eingehalten.

## Alarm

Ein ausgefallener Rechner kann seinen Ausfall nicht melden. `wache.py` nutzt dafür die geplanten Beiträge von Mastodon: Auf einer Instanz liegt eine Direktnachricht bereit, die in drei Stunden verschickt würde. Alle zehn Minuten schiebt die Wache sie weiter hinaus. Bleibt das aus, verschickt die Instanz die Nachricht von selbst. Einen weiteren Dienst braucht es nicht.

Bemerkt der Rechner selbst eine Störung, meldet er sie sofort, etwa eine nicht erreichbare Instanz, abgebrochene Läufe, einen Rückstand oder knappen Speicherplatz. Jede Störung wird einmal gemeldet und noch einmal, wenn sie behoben ist. Sonntagabends kommt eine Übersicht der Woche.

Die Wache ist vom Erheben getrennt. Nur sie meldet sich bei einer Instanz an, mit einem Zugang, der allein schreiben darf (`write:statuses`). Wer die Nachrichten bekommt, steht unter `[wache]` in `config.toml`.

## Sicherung

`sichern.py` legt die Daten in einer Nextcloud ab. Dafür genügt ein einzelner Ordner, der dort per Link mit Passwort und dem Recht zum Bearbeiten freigegeben ist. Der Rechner bekommt so keinen Zugang zum übrigen Konto.

Alle sechs Stunden geht hinauf, was noch fehlt. Was auf dem Rechner unverschlüsselt liegt, wird vorher mit demselben öffentlichen Schlüssel verschlüsselt wie die Rohdaten, nur die Prüfsummenlisten bleiben lesbar. Jede Datei wird zurückgelesen und verglichen. Gelöscht wird nichts. Gelingt zwei Tage lang keine Sicherung, kommt eine Nachricht der Wache.

## Einrichten

```bash
./einrichten                  # Befehle und Manpages
./einrichten --zeitplan       # dazu ein Lauf alle zehn Minuten über systemd
./einrichten --wache DATEI    # dazu der Alarm, DATEI enthält MASTODON_INSTANCE und MASTODON_TOKEN
./einrichten --sicherung      # dazu die Sicherung, Link und Passwort stehen in ~/.config/data-collector/nextcloud
```

Datenordner, Zeitraum und Instanzen stehen in `config.toml`.

Das Schlüsselpaar entsteht auf einem anderen Rechner als dem, der erhebt:

```bash
age-keygen -o privat.txt                 # privater Schlüssel, sicher und doppelt aufbewahren
age-keygen -y privat.txt                 # öffentlicher Schlüssel, gehört als empfaenger.txt in den Datenordner
```

Mit `aktiv = false` unter `[verschluesselung]` schreibt das Programm unverschlüsselt.

## Befehle

```bash
data-collector lauf                      # erledigt, was gerade fällig ist
data-collector stand                     # was erhoben ist und was aussteht
data-collector auslosen                  # lost das Panel aus
data-collector pruefen ORDNER            # vergleicht Prüfsummen, liest unverschlüsselte Dateien
data-collector pruefen ORDNER --schluessel privat.txt    # liest auch verschlüsselte
data-collector ausnehmen NAME@INSTANZ    # nimmt ein Konto nach einem Widerspruch aus der Abfrage
data-collector altbestand ORDNER DATEI   # Kandidaten aus der ersten Erhebung
data-collector --daten ORDNER lauf       # Ausprobieren in einem anderen Ordner
data-collector-wache stand               # ob ein Alarm bereitliegt und was gerade stört
data-collector-sichern stand             # was zuletzt gesichert wurde
```

Näheres in `man data-collector`, `man data-collector-wache` und `man data-collector-sichern`.

## Lizenz

GPL-3.0-or-later, siehe [LICENSE](LICENSE).
