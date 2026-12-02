# Bankovní účty: event sourcing v F#

[![CI](https://github.com/neubauerlukas207-cell/fsharp-event-sourcing/actions/workflows/ci.yml/badge.svg)](https://github.com/neubauerlukas207-cell/fsharp-event-sourcing/actions/workflows/ci.yml)

Bankovní účty postavené na **event sourcingu a CQRS** v F# (.NET 8). Stav účtu se neukládá, ale skládá z neměnných událostí. Převod mezi účty řídí **saga s kompenzací** a události leží v append-only **JSON lines** logu s optimistickou konkurencí. K tomu je malé HTTP API v Giraffe.

```
$ curl -X POST localhost:5080/transfers -d '{"from":"9f2c41d07a3b","to":"51e0aa6c2d94","amount":250.50}'
{"amount":250.50,"from":"9f2c41d07a3b","reason":null,"status":"completed","to":"51e0aa6c2d94","transferId":"c81d09e2f455"}

$ curl -X POST localhost:5080/transfers -d '{"from":"9f2c41d07a3b","to":"0b7e3f19c6a2","amount":100}'   # cílový účet je zmrazený
{"amount":100,"from":"9f2c41d07a3b","reason":"the account is frozen","status":"compensated",...}     # HTTP 422, peníze se vrátily

$ curl -X POST localhost:5080/accounts/9f2c41d07a3b/deposits -H 'If-Match: "2"' -d '{"amount":10}'
{"actualVersion":4,"error":"concurrency_conflict","expectedVersion":2,...}                            # HTTP 409

$ head -2 data/accounts.jsonl
{"stream":"account-9f2c41d07a3b","timestamp":"2026-12-02T10:26:00.9550804+00:00","events":[{"version":1,"position":1,"type":"AccountOpened","data":{"owner":"Alice"}}]}
{"stream":"account-9f2c41d07a3b","timestamp":"2026-12-02T10:26:01.4423580+00:00","events":[{"version":2,"position":2,"type":"MoneyDeposited","data":{"amount":1000}}]}
```

## Jak to funguje

```
            příkaz                                   dotaz
              │                                        │
              ▼                                        ▼
   AccountService ── decide ──► události      ProjectionRunner (zůstatky, historie)
     │   ▲                         │                   ▲
     │   └── evolve ◄── snapshot   ▼                   │  ReadAll od poslední pozice
     │      + zbytek streamu   IEventStore ────────────┘
     │                         ├─ InMemoryEventStore
     ▼                         └─ FileEventStore (accounts.jsonl, transfers.jsonl)
  TransferSaga ── vlastní stream "transfer-<id>": Started → Debited → Credited → Completed
                                                              └──► Compensated (refund)
```

**Agregát** ([`Domain.fs`](src/Bank/Domain.fs)) jsou dvě čisté funkce:

```fsharp
val decide : AccountCommand -> AccountState -> Result<AccountEvent list, DomainError>
val evolve : AccountState -> AccountEvent -> AccountState
```

Události jsou discriminated union (`AccountOpened | MoneyDeposited | MoneyWithdrawn | TransferDebited | TransferCredited | TransferRefunded | AccountFrozen | AccountUnfrozen`). Business pravidla vrací `Result`: částka musí být kladná s nejvýš dvěma desetinnými místy, nejde vybrat víc, než je na účtu, zmrazený účet nepřijímá vklady ani výběry a účet nejde otevřít dvakrát. Pravidla jsou zapsaná v malém výpočetním výrazu `result { ... }`.

| Část | Soubor | Co dělá |
|---|---|---|
| Event store | [`EventStore.fs`](src/Bank/EventStore.fs) | streamy s verzí, globální pozice pro projekce, `ExpectedVersion = Any \| NoStream \| Exactly n` |
| Souborový store | [`FileEventStore.fs`](src/Bank/FileEventStore.fs) | append-only JSON lines, **jeden řádek = jeden commit** (atomický i pro víc událostí), `fsync` po zápisu, při startu zahodí neúplný poslední řádek po pádu a poškozený řádek uprostřed ohlásí |
| Serializace | [`Serialization.fs`](src/Bank/Serialization.fs) | ruční kodeky – formát na disku je kontrakt, přejmenování případu v DU ho nesmí tiše rozbít |
| Snapshoty | [`Snapshots.fs`](src/Bank/Snapshots.fs) | každých N událostí; načtení = snapshot + zbytek streamu; snapshot je jen cache (poškozený se ignoruje) |
| Příkazy | [`AccountService.fs`](src/Bank/AccountService.fs) | načti → rozhodni → zapiš s `Exactly verze`; při souběhu zopakuje (s náhodným čekáním), s `If-Match` vrátí konflikt |
| Saga | [`TransferSaga.fs`](src/Bank/TransferSaga.fs) | process manager s vlastním streamem; po pádu ho `ResumePending` dokončí (volá se při startu) |
| Projekce | [`Projections.fs`](src/Bank/Projections.fs) | zůstatky a historie s průběžným zůstatkem; čtení projekci dožene, takže klient vidí své zápisy |
| API | [`Api.fs`](src/Bank.Api/Api.fs) | Giraffe; zápisy přes agregát, čtení z projekcí |

### Převod a kompenzace

Převod se týká dvou agregátů, takže nejde provést jednou transakcí. Saga si po každém kroku zapíše, kam došla:

1. `TransferStarted` → odepsat ze zdroje (`DebitForTransfer`). Když to neprojde (nedostatek peněz), zapíše `TransferFailed` a není co vracet.
2. `SourceDebited` → připsat na cíl (`CreditFromTransfer`). Když cíl neexistuje nebo je zmrazený, vrátí peníze zdroji (`RefundTransfer`) a zapíše `TransferCompensated`.
3. `TargetCredited` → `TransferCompleted`.

Všechny tři příkazy nad účtem jsou **idempotentní podle `TransferId`**. Když proces spadne mezi zápisem do účtu a zápisem do sagy, saga po obnovení krok zopakuje a peníze se nepřesunou dvakrát. Stejný mechanismus dává API hlavičku `Idempotency-Key`.

## API

| Metoda | Cesta | |
|---|---|---|
| `POST` | `/accounts` `{"owner":"Alice"}` | otevře účet → `201` + `Location` |
| `POST` | `/accounts/{id}/deposits` `{"amount":100}` | vklad |
| `POST` | `/accounts/{id}/withdrawals` `{"amount":30}` | výběr |
| `POST` | `/accounts/{id}/freeze` `{"reason":"..."}`, `/unfreeze` | zmrazení |
| `POST` | `/transfers` `{"from","to","amount"}` | převod (volitelně `Idempotency-Key`) → `200` nebo `422` se stavem `failed` / `compensated` |
| `GET` | `/accounts`, `/accounts/{id}`, `/accounts/{id}/history` | zůstatky a historie z projekcí |
| `GET` | `/transfers/{id}` | stav převodu |

Odpovědi na účet nesou `ETag` s verzí; `If-Match: "3"` u zápisu zajistí, že se provede jen nad touto verzí (jinak `409`). Porušení business pravidla vrací `422` s kódem chyby (`insufficient_funds`, `account_frozen` …), neznámý účet `404`.

## Testy

**65 testů** v Expecto, z toho 6 property testů FsCheck (každý 200 náhodných případů):

- **Given–when–then nad událostmi:** `Given [AccountOpened "Alice"; MoneyDeposited 50m] |> When (Withdraw 80m) |> ThenFails (InsufficientFunds(50m, 80m))` – všechna pravidla včetně idempotence kroků převodu.
- **Event store** – stejná sada testů pro in-memory i souborovou implementaci: pořadí, verze, **konflikt dvou zapisovatelů se stejnou očekávanou verzí**, paralelní zápisy. Pro soubor navíc přežití restartu, „useknutý“ poslední zápis a poškozený řádek.
- **Saga** – úspěch, nedostatek peněz, kompenzace u zmrazeného i neexistujícího účtu, dvojí spuštění se stejným Id, **simulovaný pád** po odepsání i po připsání a následné dokončení.
- **Služba a snapshoty** – 200 paralelních vkladů bez ztráty, `If-Match` konflikt, načtení přes snapshot (ověřené podvrženým snapshotem).
- **HTTP API** přes `TestServer`.
- **Property testy:**
  - *replay = stejný stav:* náhodná posloupnost příkazů dává stejný stav živě, ze snapshotu, bez snapshotu i po znovuotevření souboru (a odpovídá modelu, který aplikuje `decide`/`evolve` přímo),
  - *převody nemění součet peněz:* náhodné účty a převody včetně neúspěšných, kompenzovaných a mezi zmrazenými účty; po každém kroku sedí součet a žádný zůstatek není záporný, projekce souhlasí se stavem agregátů,
  - kodeky událostí, commitů a snapshotů přežijí cestu přes JSON (včetně diakritiky a uvozovek).

Že testy něco hlídají, jsem ověřil schválně zanesenými chybami: odepsání bez kontroly zůstatku, kompenzace bez vrácení peněz, store ignorující očekávanou verzi a `evolve` zapomínající na refund. Pokaždé selhaly 4 testy.

CI navíc kontroluje formátování (Fantomas) a spouští [smoke test](scripts/smoke.sh): nastartuje API se souborovým úložištěm, provede převody (úspěšný, nad zůstatek, na zmrazený účet), zkontroluje zůstatky, server restartuje a ověří, že se stav obnovil z logu.

## Spuštění

Potřeba je .NET 8 SDK.

```bash
dotnet run --project src/Bank.Api -- --urls http://localhost:5080 --data-dir ./data   # data v souborech
dotnet run --project src/Bank.Api                                                      # jen v paměti
dotnet run --project tests/Bank.Tests                                                  # testy
dotnet tool restore && dotnet fantomas --check src tests                               # formátování
./scripts/smoke.sh                                                                     # smoke test (curl + jq, po dotnet build -c Release)
```

## Omezení a další kroky

Souborový store drží všechny události v paměti a do souboru smí psát jen jeden proces. Projekce se počítají v paměti při čtení, takže je po restartu potřeba přehrát celý log. Měna je jen jedna a částky jsou `decimal`. Další kroky by byly store nad databází (PostgreSQL s unikátním indexem na `(stream, version)`), perzistentní projekce s uloženou pozicí, upcasting starších verzí událostí a odesílání sagy přes frontu místo přímého volání.
