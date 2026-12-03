# Norto Connector

Ein kleiner Container in Ihrem Netz. Er liest Lieferanten, Werke, Materialien und Bezugsquellen aus Ihrem ERP und
schickt sie verschlüsselt an Norto.

- **Nur ausgehend:** HTTPS (443) zu `connect.norto.ai`. Keine offenen Ports, kein VPN, Norto greift nie in Ihr Netz.
- **Sie bestimmen, was gelesen wird:** die Abfragen stehen bei Ihnen in `connector.yml`. Norto kann keine Abfragen
  schicken oder ändern. Der Connector führt nur `SELECT` aus und lehnt alles andere beim Start ab.
- **Nur lesen:** eigener Datenbank-Login mit Leserecht nur auf die Views, die Sie freigeben.
- **Zugangsdaten bleiben bei Ihnen** (nur in der `.env`, nie geloggt, nie gesendet).
- **Ende-zu-Ende verschlüsselt und signiert** (HPKE nach RFC 9180, Ed25519), zusätzlich zu TLS 1.3.
- **Offener Code, signiertes Image:** jede Version ist ein Tag in diesem Repo, das Image in GHCR ist mit cosign signiert.

## Installation (etwa 10 Minuten)

Voraussetzung: ein Server mit Docker (Linux, amd64 oder arm64), der die Datenbank und `connect.norto.ai:443` erreicht.

1. **Login und Views anlegen.** Beispiele für Dynamics AX (SQL Server) und Odoo (Postgres) stehen oben in
   `connector.dynamics-ax.yml` bzw. `connector.odoo.yml`.
   Am einfachsten tragen Sie in der `connector.yml` unter `tables:` nur die Namen der Views ein; der Connector
   schickt sie unverändert und Norto filtert, was davon gebraucht wird.
2. **Dateien holen** (aus dem neuesten [Release](../../releases/latest)):
   ```bash
   mkdir norto-connector && cd norto-connector
   curl -LO https://github.com/Friedrich-X/norto-connector/releases/latest/download/compose.yml
   curl -L -o .env https://github.com/Friedrich-X/norto-connector/releases/latest/download/env.example
   curl -L -o connector.yml https://github.com/Friedrich-X/norto-connector/releases/latest/download/connector.dynamics-ax.yml
   ```
3. **`.env` ausfüllen:** Datenbank-Zugang und den **Kopplungscode** aus Norto → Einstellungen → Schnittstellen
   (`NORTO_ENROLL_CODE`, 15 Minuten gültig).
4. **Prüfen, ohne etwas zu senden:**
   ```bash
   docker compose run --rm norto-connector check     # Verbindung, Pflichtfelder, Anzahl Zeilen
   docker compose run --rm norto-connector preview --out - > vorschau.ndjson   # was gesendet würde
   ```
5. **Starten:**
   ```bash
   docker compose up -d
   ```
   Der Connector koppelt sich mit dem Code, meldet sich in Norto mit Version und Zustand und gleicht ab: Änderungen
   alle 15 Minuten, voller Abgleich täglich um 03:00. In Norto sehen Sie den Connector unter Einstellungen →
   Schnittstellen. Den Code danach aus der `.env` löschen.

## Update

```bash
docker compose pull && docker compose up -d
```

`compose.yml` zeigt auf `:0`, also jede Version 0.x (vor 1.0 gibt es kein Tag `:1`). Was sich geändert hat, steht in den
[Releases](../../releases). Signatur prüfen:

```bash
cosign verify ghcr.io/friedrich-x/norto-connector:0 \
  --certificate-identity-regexp '^https://github.com/Friedrich-X/norto-connector/' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

## Betrieb

| Befehl (`docker compose exec norto-connector /norto-connector …`) | Was                                    |
| ----------------------------------------------------------------- | -------------------------------------- |
| `status`                                                          | Kopplung, letzter Lauf, letzter Fehler |
| `once --full`                                                     | sofort voller Abgleich                 |
| `check`                                                           | Quelle und Pflichtfelder prüfen        |

- **Abschalten:** `docker compose down`, danach fließen keine Daten mehr. In Norto lässt sich der Connector zusätzlich
  sperren.
- **Neu koppeln:** neuen Code in Norto erzeugen, in die `.env` eintragen, `docker compose up -d`.
- **Logs:** JSON auf stdout (`docker compose logs`), nie Zeilendaten, nie Zugangsdaten.
- **Quellen:** `sqlserver` (Dynamics AX/NAV/BC, Sage, …) und `postgres` (Odoo, eigene Systeme). MySQL, Oracle, HANA
  und CSV folgen.

## Ausprobieren ohne eigenes ERP

`test/compose.yml` startet ein Beispiel-ERP (Postgres), den Connector (veröffentlichtes Image) und eine
Norto-Gegenstelle, die alles entschlüsselt anzeigt. Alle drei hängen in einem Netz ohne Internet.

```bash
cd test && docker compose up -d --build
docker compose logs -f norto                      # was bei Norto ankommt, entschlüsselt
docker compose logs erp | grep norto_read         # was der Connector in der Datenbank abfragt
docker compose exec erp psql -U postgres erp      # Daten ändern, z. B. UPDATE lieferanten SET name = 'Neu' WHERE nr = '70012';
docker compose exec connector /norto-connector once   # sofort abgleichen statt auf den Zeitplan zu warten
docker compose down -v                            # alles wieder weg
```

Die Tabellen enthalten auch IBAN, Umsatz und Einkaufspreise. Sie tauchen in keiner Lieferung auf, weil der Login
`norto_read` nur die drei Views lesen darf.

## Entwicklung

```bash
go test ./...                          # braucht Docker für die Datenbank-Tests (-short überspringt sie)
go run ./cmd/norto-fake                # Norto-Gegenstelle lokal, druckt einen Kopplungscode
```

Release: Tag `v1.2.3` pushen, GitHub Actions testet, baut für amd64 und arm64, signiert und veröffentlicht.
