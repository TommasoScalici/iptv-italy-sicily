# IPTV Italy & Sicily (LCN)

Lista M3U dei canali in chiaro del Digitale Terrestre italiano e delle emittenti regionali della Sicilia, ordinata per numerazione LCN e allineata alla guida EPG `epgshare01` (`epg_ripper_IT1.xml.gz`).

## Verifica locale (`.NET 10+`)

Lo script [scripts/check_playlist.cs](scripts/check_playlist.cs) non richiede dipendenze esterne e verifica:
- Raggiungibilità dei flussi HLS/DASH (con risoluzione massima e bitrate)
- Validità dei loghi (`tvg-logo`)
- Coerenza LCN (`tvg-chno` univoci e ordinati, scadenza token)
- Corrispondenza esatta dei `tvg-id` con il file EPG

Esecuzione standard:

```powershell
dotnet run --file scripts/check_playlist.cs
```

Opzioni principali:
- `--strict`: esce con codice di errore anche per warning su loghi, EPG o controlli statici
- `--json <path>`: salva il report completo in formato JSON
- `--probe-urls <path>`: testa una lista di flussi candidati (`Nome|URL`)
- `--dump-epg <path>`: esporta tutti i `<channel id="...">` presenti nell'EPG
- `--skip-logos` / `--skip-epg`: salta il controllo loghi o EPG
- `--concurrency <int>` / `--timeout <int>`: regola parallelismo e timeout HTTP
