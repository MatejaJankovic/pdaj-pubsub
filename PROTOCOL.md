# Protokol pub/sub servera

Oba servera (Rust i Kotlin) implementiraju **isti** protokol, tako da ih isti testovi
(`tests/`) i isti generator opterećenja (`loadgen/`) mogu koristiti bez izmena.

## Transport

- TCP, podrazumevani port **7000**.
- Tekstualni protokol, UTF-8.
- Jedna komanda ili odgovor po liniji; linija se završava sa `\n` (`\r\n` se takođe prihvata).
- Maksimalna dužina linije: **1 MiB** (1 048 576 bajtova, bez `\n`). Ako klijent pošalje dužu
  liniju, server odgovara sa `ERROR line too long` i zatvara vezu.

## Komande (klijent → server)

Ključna reč komande se ne razlikuje po velikim i malim slovima (`subscribe` = `SUBSCRIBE`),
a tema i poruka se razlikuju.

| Komanda | Značenje | Odgovor |
|---|---|---|
| `SUBSCRIBE <topic>` | pretplata na temu | `OK SUBSCRIBE <topic>` |
| `UNSUBSCRIBE <topic>` | otkazivanje pretplate | `OK UNSUBSCRIBE <topic>` |
| `PUBLISH <topic> <message>` | slanje poruke svim pretplatnicima teme | nema (fire-and-forget) |

- `<topic>` je neprazan niz znakova **bez razmaka**.
- `<message>` je **ostatak linije** posle prvog razmaka iza teme; sme da sadrži razmake i sme
  da bude prazan (`PUBLISH vesti ` šalje praznu poruku).
- Ponovljena pretplata na istu temu nije greška (idempotentno), kao ni odjava sa teme na koju
  klijent nije pretplaćen. U oba slučaja server šalje `OK ...`.
- Izdavač koji je i sam pretplaćen na temu dobija i svoju poruku.

## Poruke (server → klijent)

| Poruka | Kada |
|---|---|
| `OK SUBSCRIBE <topic>` / `OK UNSUBSCRIBE <topic>` | potvrda pretplate/odjave |
| `MESSAGE <topic> <message>` | isporuka objavljene poruke pretplatniku |
| `ERROR <razlog>` | neispravna komanda; veza ostaje otvorena (osim za `line too long` i `invalid utf-8`) |

Razlozi grešaka (isti tekst u oba servera):

| Ulaz | Odgovor |
|---|---|
| prazna linija | `ERROR empty command` |
| nepoznata komanda | `ERROR unknown command` |
| `SUBSCRIBE`/`UNSUBSCRIBE`/`PUBLISH` bez teme | `ERROR missing topic` |
| `SUBSCRIBE a b` (razmak u temi) | `ERROR invalid topic` |
| `PUBLISH topic` bez razmaka i poruke | `ERROR missing message` |
| linija duža od 1 MiB | `ERROR line too long` + zatvaranje veze |
| neispravan UTF-8 | `ERROR invalid utf-8` + zatvaranje veze |

## Redosled i isporuka

- Poruke jednom klijentu stižu redom kojim ih je server obradio.
- Odgovori `OK`/`ERROR` idu kroz isti red kao i `MESSAGE`. Kada klijent primi `OK SUBSCRIBE x`,
  pretplata je sigurno aktivna.
- Poruka objavljena baš u trenutku pretplate ili odjave može stići i neposredno pre
  `OK SUBSCRIBE x`, odnosno posle `OK UNSUBSCRIBE x`.

## Spori potrošači

Svaki klijent ima **ograničen izlazni red od 1024 poruke**. Ako je red pun u trenutku objave
(klijent ne čita dovoljno brzo), poruka se **odbacuje samo za tog klijenta**, a server uvećava
brojač odbačenih poruka. Ostali pretplatnici nisu pogođeni, a izdavač se nikad ne blokira.
Potvrde `OK`/`ERROR` se ne odbacuju (čeka se mesto u redu).

Ista politika je u oba servera, da bi poređenje performansi bilo fer.

## Primer sesije

```
A → SUBSCRIBE sport
A ← OK SUBSCRIBE sport
B → PUBLISH sport Zvezda je pobedila 3:1
A ← MESSAGE sport Zvezda je pobedila 3:1
A → UNSUBSCRIBE sport
A ← OK UNSUBSCRIBE sport
B → PUBLISH sport ovo niko ne prima
B → HELLO
B ← ERROR unknown command
```
